// Package redis is the driver of the queue for Redis and Valkey, which speak
// the same protocol.
//
// [Open] takes the address of the server as a URL:
//
//	redis://user:password@localhost:6379/0
//	rediss://user:password@redis.example.com:6379/0
//	unix:///run/redis/redis.sock?db=0
//
// rediss uses TLS and checks the certificate of the server. unix is a Unix
// socket of this host, whose file permissions say who can connect. Write an @
// in its path as %40.
//
// # What the server needs
//
//   - "appendonly yes". Without it, a restart of the server loses the messages
//     that wait.
//   - "maxmemory-policy noeviction", the default. Any other policy can delete
//     messages when the memory is full.
//
// # How it works
//
// Every message of a key waits in order. A receiver takes the oldest message of
// a key that has none in work, and holds the key with a lease of 15 seconds,
// which the queue renews until the Ack. When the receiver dies, the lease ends
// and another receiver gets the message. Each step is one script on the server,
// so no failure leaves a step half done. When a Receive loses its reply, for
// example because the server did not answer in time, the queue tries once each
// second to give the message back, until the server answers.
//
// The server deletes a destination that nobody used for one hour, with its
// messages. A destination in use keeps every message until its Ack.
//
// # Log of the client
//
// Every error reaches the caller. [Open] turns off the log of the client
// go-redis, which writes plain text to standard error, for the whole program.
package redis

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/internal/port"
	client "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
)

const (
	// leaseTime is how long a receiver holds a key without a renewal. The
	// gateway holds the messages of a station for 30 seconds, so the station
	// stays connected when a core instance dies.
	leaseTime = 15 * time.Second
	// renewals is how many times a lease is renewed before it can end.
	renewals = 3
	// pollTime is how often a waiting receiver asks the server when no signal
	// arrives. It finds the messages of a receiver that died.
	pollTime = time.Second
	// keepTime is how long the server keeps a destination that nobody uses.
	keepTime = time.Hour
	// doneTime is how long the server remembers a stored message and an ended
	// work. The client sends a script again, for at most half this time, when
	// it lost the reply.
	doneTime = time.Minute
	// closeTime bounds the calls that go on after the context of the caller has
	// ended.
	closeTime = 5 * time.Second
	// closeLimit bounds Close. It is longer than a call to a server that
	// answers.
	closeLimit = 2 * time.Second
	// closeCalls is how many messages Close gives back at the same time.
	closeCalls = 16
	// oneResult is the result of a goroutine that nobody may wait for.
	oneResult = 1
	// oneCall is what a call to the server adds to the active ones.
	oneCall = 1
	// oneSignal is how many signals wait for the receivers of a destination.
	oneSignal = 1
	// none is the count when nothing is left.
	none = 0
)

// The fields of the reply of receive.lua.
const (
	memberField = iota
	readyField
	fields
)

// errAddress reports an address that the client cannot read. The client and
// net/url repeat a part of the address in their errors, and it can be a part of
// the password: a /, a ? or a # that is not escaped ends the host inside it. So
// their text is left out.
var errAddress = errors.New("redis: cannot read the address: want a " +
	"redis://, rediss:// or unix:// URL with valid options, such as " +
	"redis://user:password@host:port/database; in the password, write %25 " +
	"for %, %2F for /, %3F for ?, and %23 for #; in a path, write %40 " +
	"for @")

// errSilent reports a server that does not answer.
var errSilent = errors.New("the server does not answer")

// timing holds the times that the tests shorten.
type timing struct {
	lease, poll, keep time.Duration
}

// Queue is a connection to a Redis or Valkey server. It implements
// [ocppqueue.Queue]. Use [Open].
type Queue struct {
	client  *client.Client
	signals *client.PubSub
	// held holds the deliveries in work, whose lease the queue renews.
	held map[*delivery]struct{}
	// lost holds the calls that lost the reply of the server, by token.
	lost map[string]lostWork
	// wakes holds one channel for each destination that this queue reads. A
	// value in it wakes one receiver.
	wakes map[string]chan struct{}
	// done is closed by Close.
	done    chan struct{}
	scripts scripts
	timing  timing
	// loops counts the goroutines of the queue, and active the calls that talk
	// to the server.
	loops, active sync.WaitGroup
	// mu guards held, lost, wakes, closed and the ended field of the
	// deliveries.
	mu     sync.Mutex
	closed bool
}

// Open connects to the server at address, a redis://, rediss:// or unix:// URL,
// and checks that it answers.
func Open(ctx context.Context, address string) (*Queue, error) {
	return openWith(ctx, address, timing{
		lease: leaseTime, poll: pollTime, keep: keepTime,
	})
}

func openWith(
	ctx context.Context,
	address string,
	times timing,
) (*Queue, error) {
	options, err := client.ParseURL(address)
	if err != nil || isCut(address) {
		return nil, errAddress
	}

	// Without it a call waits for the timeout of the client, 5 seconds or more,
	// when the server hangs.
	options.ContextTimeoutEnabled = true

	// The program that uses the queue owns standard error.
	logging.Disable()

	server := client.NewClient(options)

	err = server.Ping(ctx).Err()
	if err != nil {
		_ = server.Close()

		return nil, fmt.Errorf("redis: connect: %w", err)
	}

	queue := &Queue{
		client:  server,
		signals: server.Subscribe(ctx),
		held:    map[*delivery]struct{}{},
		lost:    map[string]lostWork{},
		wakes:   map[string]chan struct{}{},
		done:    make(chan struct{}),
		scripts: newScripts(),
		timing:  times,
		loops:   sync.WaitGroup{},
		active:  sync.WaitGroup{},
		mu:      sync.Mutex{},
		closed:  false,
	}

	queue.loops.Go(queue.listen)
	queue.loops.Go(queue.renew)
	queue.loops.Go(queue.recoverLost)

	return queue, nil
}

// isCut reports whether a character of the password ended the host or the path
// of an address that the client can read. A # begins a part of the URL that the
// client ignores. After a /, the rest of the password and the @ are in the path
// of the socket, or in the options after a ?. The error of the connection would
// show them.
func isCut(address string) bool {
	// An @ that is left in the path or in the options was not escaped.
	location, err := url.Parse(strings.ReplaceAll(address, "%40", "_"))

	return err != nil || strings.Contains(address, "#") ||
		strings.Contains(location.Path+location.RawQuery, "@")
}

// Publish puts msg on destination. See [ocppqueue.Queue].
func (q *Queue) Publish(
	ctx context.Context,
	destination string,
	msg ocppqueue.Message,
) error {
	err := q.store(ctx, destination, msg)
	if err != nil {
		return fmt.Errorf("redis publish: %w", err)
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
		return nil, fmt.Errorf("redis receive: %w", err)
	}

	return taken, nil
}

// Close gives back the messages in work and ends the connection. See
// [ocppqueue.Queue]. When the server does not answer, Close ends after 2
// seconds with an error. The messages in work then arrive again when their
// lease ends.
func (q *Queue) Close() error {
	q.mu.Lock()

	if q.closed {
		q.mu.Unlock()

		return nil
	}

	q.closed = true
	close(q.done)
	q.mu.Unlock()

	left := make(chan error, oneResult)

	go func() { left <- q.leave() }()

	var err error

	select {
	case err = <-left:
	case <-time.After(closeLimit):
		err = errors.Join(errSilent, q.client.Close())
	}

	if err != nil {
		return fmt.Errorf("redis close: %w", err)
	}

	return nil
}

// leave is Close without its limit.
func (q *Queue) leave() error {
	// No new call starts, so held no longer grows.
	q.active.Wait()

	err := errors.Join(q.giveAllBack(), q.signals.Close())

	q.loops.Wait()

	return errors.Join(err, q.client.Close())
}

// begin counts one more call to the server. The caller calls done when it
// ends.
func (q *Queue) begin() (func(), error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return nil, ocppqueue.ErrClosed
	}

	q.active.Add(oneCall)

	return q.active.Done, nil
}

// answer is what a detached call returned.
type answer[T any] struct {
	value T
	err   error
}

// detach runs call, a call to the server that must end even when ctx does.
// Otherwise the server could hand out a message that nobody takes. When ctx
// ends first, the caller returns at once and drop gets the value.
//
//nolint:ireturn // T is a type that the caller chooses, not an interface.
func detach[T any](
	ctx context.Context,
	queue *Queue,
	call func(ctx context.Context) (T, error),
	drop func(value T),
) (T, error) {
	var left T

	done, err := queue.begin()
	if err != nil {
		return left, err
	}

	answers := make(chan answer[T])

	go func() {
		defer done()

		callCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx), closeTime,
		)
		defer cancel()

		value, err := call(callCtx)

		select {
		case answers <- answer[T]{value: value, err: err}:
		case <-ctx.Done():
			drop(value)
		}
	}()

	select {
	case got := <-answers:
		return got.value, got.err
	case <-ctx.Done():
		return left, fmt.Errorf("wait for the server: %w", ctx.Err())
	}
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
		return fmt.Errorf("before the message was sent: %w", err)
	}

	done, err := q.begin()
	if err != nil {
		return err
	}

	defer done()

	err = q.scripts.publish.Run(
		ctx, q.client, keysOf(destination),
		encodeKey(msg.Key), rand.Text(), msg.Body,
		q.timing.keep.Milliseconds(), channelOf(destination),
		doneTime.Milliseconds(),
	).Err()
	if err != nil {
		return fmt.Errorf("store the message: %w", err)
	}

	return nil
}

// wait is Receive without the text around its errors.
func (q *Queue) wait(
	ctx context.Context,
	destination string,
) (*delivery, error) {
	wake, err := q.wakeOf(ctx, destination)
	if err != nil {
		return nil, err
	}

	for {
		taken, err := q.take(ctx, destination, wake)
		if err != nil || taken != nil {
			return taken, err
		}

		select {
		case <-ctx.Done():
		case <-q.done:
		case <-wake:
		}
	}
}

// wakeOf returns the channel that wakes the receivers of destination. The first
// receiver of a destination subscribes to its signals.
func (q *Queue) wakeOf(
	ctx context.Context,
	destination string,
) (chan struct{}, error) {
	err := port.CheckDestination(destination)
	if err != nil {
		return nil, err
	}

	channel := channelOf(destination)

	q.mu.Lock()
	wake, known := q.wakes[channel]

	if !known {
		wake = make(chan struct{}, oneSignal)
		q.wakes[channel] = wake
	}

	q.mu.Unlock()

	if known {
		return wake, nil
	}

	return detach(
		ctx, q,
		func(ctx context.Context) (chan struct{}, error) {
			// When this fails, the client subscribes again by itself. Until
			// then the receivers ask the server at each poll.
			_ = q.signals.Subscribe(ctx, channel)

			return wake, nil
		},
		func(chan struct{}) {},
	)
}

// take asks the server for the next message of destination. It returns nil when
// no key is ready.
func (q *Queue) take(
	ctx context.Context,
	destination string,
	wake chan struct{},
) (*delivery, error) {
	err := ctx.Err()
	if err != nil {
		// This receiver may have used a signal that another one needs.
		signal(wake)

		return nil, fmt.Errorf("wait for a message: %w", err)
	}

	return detach(
		ctx, q,
		func(ctx context.Context) (*delivery, error) {
			return q.ask(ctx, destination, wake)
		},
		func(taken *delivery) {
			// The receiver has left, so the message goes to another one.
			if taken != nil {
				_ = taken.Release(ctx)
			}
		},
	)
}

// ask is the call of take.
func (q *Queue) ask(
	ctx context.Context,
	destination string,
	wake chan struct{},
) (*delivery, error) {
	token := rand.Text()

	reply, err := q.scripts.receive.Run(
		ctx, q.client, keysOf(destination),
		token, q.timing.lease.Milliseconds(), q.timing.keep.Milliseconds(),
	).Slice()
	if errors.Is(err, client.Nil) {
		return nil, nil //nolint:nilnil // No message is no error here.
	}

	if err != nil {
		q.lose(destination, token)

		return nil, fmt.Errorf("take a message: %w", err)
	}

	message, more, err := readReply(reply)
	if err != nil {
		return nil, err
	}

	if more {
		signal(wake)
	}

	taken := &delivery{
		queue:       q,
		ended:       nil,
		destination: destination,
		token:       token,
		message:     message,
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.held[taken] = struct{}{}

	return taken, nil
}

// readReply reads what receive.lua returns: the message, and whether more keys
// are ready.
func readReply(reply []any) (stored, bool, error) {
	if len(reply) != fields {
		return stored{}, false, fmt.Errorf("%w: reply", errStored)
	}

	member, isText := reply[memberField].(string)
	ready, isNumber := reply[readyField].(int64)

	if !isText || !isNumber {
		return stored{}, false, fmt.Errorf("%w: reply", errStored)
	}

	message, err := parse(member)

	return message, ready > none, err
}

// finish ends the work on a message. It removes the message with this number,
// or keeps it when number is empty.
func (q *Queue) finish(
	ctx context.Context,
	ended *delivery,
	number string,
) error {
	kept, err := q.scripts.finish.Run(
		ctx, q.client, keysOf(ended.destination),
		encodeKey(ended.message.msg.Key), ended.token, number,
		channelOf(ended.destination), q.timing.keep.Milliseconds(),
		doneTime.Milliseconds(),
	).Bool()
	if err != nil {
		return fmt.Errorf("end the work: %w", err)
	}

	if !kept {
		return ocppqueue.ErrLost
	}

	return nil
}

// giveBack releases a message, also when ctx has ended.
func (q *Queue) giveBack(ctx context.Context, ended *delivery) error {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), closeTime,
	)
	defer cancel()

	err := q.finish(ctx, ended, "")
	if err != nil && !errors.Is(err, ocppqueue.ErrLost) {
		q.lose(ended.destination, ended.token)
	}

	return err
}

// giveAllBack releases every message in work, for Close.
func (q *Queue) giveAllBack() error {
	q.mu.Lock()

	held := make([]*delivery, none, len(q.held))

	for each := range q.held {
		if each.ended == nil {
			each.ended = ocppqueue.ErrLost
		}

		held = append(held, each)
	}

	clear(q.held)
	q.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), closeTime)
	defer cancel()

	q.giveBackLost(ctx)

	return q.finishAll(ctx, held)
}

// finishAll releases the messages, several at a time, so that many of them fit
// in closeLimit also when each call takes some milliseconds.
func (q *Queue) finishAll(ctx context.Context, held []*delivery) error {
	var group sync.WaitGroup

	failed := make([]error, len(held))
	turns := make(chan struct{}, closeCalls)

	for index, each := range held {
		turns <- struct{}{}

		group.Go(func() {
			defer func() { <-turns }()

			err := q.finish(ctx, each, "")
			if !errors.Is(err, ocppqueue.ErrLost) {
				failed[index] = err
			}
		})
	}

	group.Wait()

	return errors.Join(failed...)
}

// listen wakes the receivers: one when the server signals a ready key, and one
// of each destination at every poll.
func (q *Queue) listen() {
	ticker := time.NewTicker(q.timing.poll)
	defer ticker.Stop()

	signals := q.signals.Channel()

	for {
		select {
		case <-q.done:
			return
		case message, open := <-signals:
			if open {
				q.wake(message.Channel)
			}
		case <-ticker.C:
			q.wakeAll()
		}
	}
}

func (q *Queue) wake(channel string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	wake, known := q.wakes[channel]
	if known {
		signal(wake)
	}
}

func (q *Queue) wakeAll() {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, wake := range q.wakes {
		signal(wake)
	}
}

// signal wakes one receiver. When a signal already waits, that one is enough:
// the receiver that takes a message signals again when more are ready.
func signal(wake chan struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// renew renews the lease of the messages in work until Close.
func (q *Queue) renew() {
	ticker := time.NewTicker(q.timing.lease / renewals)
	defer ticker.Stop()

	for {
		select {
		case <-q.done:
			return
		case <-ticker.C:
			q.renewHeld()
		}
	}
}

// renewHeld renews each lease once. A failed call is tried again at the next
// tick. A lease that ends meanwhile shows up at the Ack.
func (q *Queue) renewHeld() {
	ctx, cancel := context.WithTimeout(context.Background(), q.timing.lease)
	defer cancel()

	for destination, holders := range q.holders() {
		args := append([]any{
			q.timing.lease.Milliseconds(), q.timing.keep.Milliseconds(),
		}, holders...)

		_ = q.scripts.renew.Run(
			ctx, q.client, keysOf(destination), args...,
		).Err()
	}
}

// holders returns the key and the token of every message in work, for each
// destination.
func (q *Queue) holders() map[string][]any {
	q.mu.Lock()
	defer q.mu.Unlock()

	holders := map[string][]any{}

	for each := range q.held {
		holders[each.destination] = append(
			holders[each.destination],
			encodeKey(each.message.msg.Key), each.token,
		)
	}

	return holders
}
