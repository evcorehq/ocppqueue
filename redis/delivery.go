package redis

import (
	"context"
	"fmt"
	"slices"

	"github.com/evcorehq/ocppqueue"
)

// delivery is a message in work. It implements [ocppqueue.Delivery].
type delivery struct {
	queue *Queue
	// ended is what a call on an ended delivery returns, or nil while the
	// message is in work. The mutex of the queue guards it.
	ended       error
	destination string
	// token proves to the server that this delivery still has the message.
	token   string
	message stored
}

// ID returns the ID of the message. See [ocppqueue.Delivery].
func (d *delivery) ID() string {
	return d.message.id
}

// Message returns the message. See [ocppqueue.Delivery].
func (d *delivery) Message() ocppqueue.Message {
	msg := d.message.msg
	msg.Body = slices.Clone(msg.Body)

	return msg
}

// Ack removes the message. See [ocppqueue.Delivery].
func (d *delivery) Ack(ctx context.Context) error {
	err := d.end()
	if err != nil {
		return fmt.Errorf("redis ack: %w", err)
	}

	defer d.queue.active.Done()

	err = ctx.Err()
	if err == nil {
		err = d.queue.finish(ctx, d, d.message.number)
	}

	if err != nil {
		// Give the message back at once. When that fails too, the message
		// comes back when its lease ends.
		_ = d.queue.giveBack(ctx, d)

		return fmt.Errorf("redis ack: %w", err)
	}

	return nil
}

// Release gives the message back. See [ocppqueue.Delivery].
func (d *delivery) Release(ctx context.Context) error {
	err := d.end()
	if err != nil {
		return fmt.Errorf("redis release: %w", err)
	}

	defer d.queue.active.Done()

	err = d.queue.giveBack(ctx, d)
	if err != nil {
		return fmt.Errorf("redis release: %w", err)
	}

	return nil
}

// end ends the delivery once, so its lease is no longer renewed. It counts one
// more active call, in which the caller tells the server. After a Close there
// is nothing left to tell: Close gives the message back.
func (d *delivery) end() error {
	queue := d.queue

	queue.mu.Lock()
	defer queue.mu.Unlock()

	var ended error

	ended, d.ended = d.ended, ocppqueue.ErrSettled
	if ended != nil {
		return ended
	}

	if queue.closed {
		return ocppqueue.ErrLost
	}

	delete(queue.held, d)
	queue.active.Add(oneCall)

	return nil
}
