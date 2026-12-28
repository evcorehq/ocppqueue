// Package memory is the driver of the queue that keeps the messages in the
// process.
//
// Use it in tests, and in programs that run both sides of the queue in one
// process. The messages live as long as the [Broker].
package memory

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"sync"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/internal/port"
)

const (
	// first is the place of the oldest message of a key, and of the key that
	// waited longest.
	first = 0
	// second is the place after first.
	second = 1
	// one is the number of messages of a key that had none.
	one = 1
)

// entry is one message on the broker.
type entry struct {
	id  string
	msg ocppqueue.Message
}

// line holds the messages of one destination.
type line struct {
	// waiting holds the messages of each key, the oldest first. A message
	// stays at its place while it is in work.
	waiting map[string][]*entry
	// ready holds the keys that have a message and none in work, the one that
	// waited longest first.
	ready []string
}

// Broker holds the messages of every destination. It takes the place of the
// queue server: the queues that it opens share the messages. Use [NewBroker].
type Broker struct {
	lines map[string]*line
	// wake is closed and replaced when a key becomes ready or a queue closes.
	wake chan struct{}
	mu   sync.Mutex
}

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{
		lines: map[string]*line{},
		wake:  make(chan struct{}),
		mu:    sync.Mutex{},
	}
}

// Open returns a new queue on the broker, like a new connection to a server.
func (b *Broker) Open() *Queue {
	return &Queue{broker: b, held: map[*delivery]struct{}{}, closed: false}
}

// add puts added at the end of its key. The caller holds mu.
func (b *Broker) add(destination string, added *entry) {
	target := b.lines[destination]
	if target == nil {
		target = &line{waiting: map[string][]*entry{}, ready: nil}
		b.lines[destination] = target
	}

	key := added.msg.Key
	target.waiting[key] = append(target.waiting[key], added)

	if len(target.waiting[key]) == one {
		b.free(destination, key)
	}
}

// free makes key ready and wakes the receivers. The caller holds mu.
func (b *Broker) free(destination, key string) {
	target := b.lines[destination]
	target.ready = append(target.ready, key)

	b.signal()
}

// next takes the oldest message of the first ready key. The caller holds mu.
func (b *Broker) next(destination string) *entry {
	target := b.lines[destination]
	if target == nil || len(target.ready) == first {
		return nil
	}

	key := target.ready[first]
	target.ready = target.ready[second:]

	return target.waiting[key][first]
}

// remove drops the message of key that was in work. The caller holds mu.
func (b *Broker) remove(destination, key string) {
	target := b.lines[destination]
	// Clear the place, so the array of the slice does not keep the body.
	target.waiting[key][first] = nil
	rest := target.waiting[key][second:]

	if len(rest) > first {
		target.waiting[key] = rest
		b.free(destination, key)

		return
	}

	delete(target.waiting, key)

	if len(target.waiting) == first {
		delete(b.lines, destination)
	}
}

// signal wakes every receiver that waits. The caller holds mu.
func (b *Broker) signal() {
	close(b.wake)
	b.wake = make(chan struct{})
}

// Queue is one connection to a [Broker]. It implements [ocppqueue.Queue].
type Queue struct {
	broker *Broker
	// held holds the deliveries in work. The mutex of the broker guards held
	// and closed.
	held   map[*delivery]struct{}
	closed bool
}

// Publish puts msg on destination. See [ocppqueue.Queue].
func (q *Queue) Publish(
	ctx context.Context,
	destination string,
	msg ocppqueue.Message,
) error {
	err := q.store(ctx, destination, msg)
	if err != nil {
		return fmt.Errorf("memory publish: %w", err)
	}

	return nil
}

// Receive waits for the next message of destination. See [ocppqueue.Queue].
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func (q *Queue) Receive(
	ctx context.Context,
	destination string,
) (ocppqueue.Delivery, error) {
	taken, err := q.wait(ctx, destination)
	if err != nil {
		return nil, fmt.Errorf("memory receive: %w", err)
	}

	return taken, nil
}

// Close gives back the messages in work and ends the queue. See
// [ocppqueue.Queue].
func (q *Queue) Close() error {
	q.broker.mu.Lock()
	defer q.broker.mu.Unlock()

	if q.closed {
		return nil
	}

	q.closed = true

	for held := range q.held {
		held.ended = ocppqueue.ErrLost
		q.broker.free(held.destination, held.entry.msg.Key)
	}

	clear(q.held)
	q.broker.signal()

	return nil
}

// store is Publish without the text around its errors.
func (q *Queue) store(
	ctx context.Context,
	destination string,
	msg ocppqueue.Message,
) error {
	err := port.CheckMessage(destination, msg)
	if err != nil {
		return err
	}

	err = ctx.Err()
	if err != nil {
		return fmt.Errorf("before the message was stored: %w", err)
	}

	q.broker.mu.Lock()
	defer q.broker.mu.Unlock()

	if q.closed {
		return ocppqueue.ErrClosed
	}

	msg.Body = slices.Clone(msg.Body)
	q.broker.add(destination, &entry{id: rand.Text(), msg: msg})

	return nil
}

// wait is Receive without the text around its errors.
func (q *Queue) wait(
	ctx context.Context,
	destination string,
) (*delivery, error) {
	err := port.CheckDestination(destination)
	if err != nil {
		return nil, err
	}

	for {
		taken, wake, err := q.take(ctx, destination)
		if err != nil || taken != nil {
			return taken, err
		}

		select {
		case <-ctx.Done():
		case <-wake:
		}
	}
}

// take returns the next message of destination, or nil and a channel that
// closes when there may be one.
func (q *Queue) take(
	ctx context.Context,
	destination string,
) (*delivery, <-chan struct{}, error) {
	err := ctx.Err()
	if err != nil {
		return nil, nil, fmt.Errorf("wait for a message: %w", err)
	}

	q.broker.mu.Lock()
	defer q.broker.mu.Unlock()

	if q.closed {
		return nil, nil, ocppqueue.ErrClosed
	}

	found := q.broker.next(destination)
	if found == nil {
		return nil, q.broker.wake, nil
	}

	taken := &delivery{
		queue:       q,
		destination: destination,
		entry:       found,
		ended:       nil,
	}
	q.held[taken] = struct{}{}

	return taken, nil, nil
}

// delivery is a message in work. It implements [ocppqueue.Delivery].
type delivery struct {
	queue *Queue
	// ended is what a call on an ended delivery returns, or nil while the
	// message is in work. The mutex of the broker guards it.
	ended       error
	destination string
	entry       *entry
}

// ID returns the ID of the message. See [ocppqueue.Delivery].
func (d *delivery) ID() string {
	return d.entry.id
}

// Message returns the message. See [ocppqueue.Delivery].
func (d *delivery) Message() ocppqueue.Message {
	msg := d.entry.msg
	msg.Body = slices.Clone(msg.Body)

	return msg
}

// Ack removes the message. See [ocppqueue.Delivery].
func (d *delivery) Ack(ctx context.Context) error {
	failed := ctx.Err()
	if failed != nil {
		err := d.end(d.queue.broker.free)
		if err != nil {
			failed = err
		}

		return fmt.Errorf("memory ack: %w", failed)
	}

	err := d.end(d.queue.broker.remove)
	if err != nil {
		return fmt.Errorf("memory ack: %w", err)
	}

	return nil
}

// Release gives the message back. See [ocppqueue.Delivery].
func (d *delivery) Release(context.Context) error {
	err := d.end(d.queue.broker.free)
	if err != nil {
		return fmt.Errorf("memory release: %w", err)
	}

	return nil
}

// end ends the delivery once, with finish.
func (d *delivery) end(finish func(destination, key string)) error {
	d.queue.broker.mu.Lock()
	defer d.queue.broker.mu.Unlock()

	if d.ended != nil {
		ended := d.ended
		d.ended = ocppqueue.ErrSettled

		return ended
	}

	d.ended = ocppqueue.ErrSettled

	delete(d.queue.held, d)
	finish(d.destination, d.entry.msg.Key)

	return nil
}
