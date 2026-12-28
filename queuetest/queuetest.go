// Package queuetest checks that a driver of the queue keeps the rules of
// package ocppqueue.
//
// The tests of a driver call [Run] with a function that opens one more
// connection to the same server:
//
//	func TestQueue(t *testing.T) {
//		broker := memory.NewBroker()
//
//		queuetest.Run(t, func(*testing.T) ocppqueue.Queue {
//			return broker.Open()
//		})
//	}
//
// Each check uses destinations of its own, so all checks can share one server.
//
// How a driver learns that a receiver died without a Close differs for each
// server. So each driver tests that case itself.
package queuetest

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/evcorehq/ocppqueue"
)

const (
	// waitTime bounds every call that must succeed.
	waitTime = 10 * time.Second
	// quietTime is how long a call that must find nothing waits.
	quietTime = 200 * time.Millisecond
	// perKey is how many messages each key gets in the order check.
	perKey = 20
	// keys is how many keys the order check uses.
	keys = 4
	// receivers is how many receivers read at once in the order check.
	receivers = 4
	// busyKeys is how many keys the starvation check holds in work.
	busyKeys = 40
	// none is the count when no message is left.
	none = 0

	key    = "default/cp-1"
	body   = "body"
	first  = "first"
	second = "second"

	publish = "Publish"
	receive = "Receive"
)

// Open opens one more connection to the server under test. The connections
// share its messages. [Run] closes each one.
type Open func(t *testing.T) ocppqueue.Queue

// Run runs every check against the driver that open connects to. The checks
// run in parallel.
func Run(t *testing.T, open Open) {
	t.Helper()

	checks := []struct {
		check func(t *testing.T, server server)
		name  string
	}{
		{name: "Delivers", check: checkDelivers},
		{name: "Destinations", check: checkDestinations},
		{name: "AnyBytes", check: checkAnyBytes},
		{name: "OrderPerKey", check: checkOrderPerKey},
		{name: "OrderAcrossQueues", check: checkOrderAcrossQueues},
		{name: "OneAtATime", check: checkOneAtATime},
		{name: "NoStarvation", check: checkNoStarvation},
		{name: "ReceiveWaits", check: checkReceiveWaits},
		{name: "ReleaseRedelivers", check: checkReleaseRedelivers},
		{name: "FailedAckRedelivers", check: checkFailedAckRedelivers},
		{name: "EndsOnce", check: checkEndsOnce},
		{name: "InvalidMessage", check: checkInvalidMessage},
		{name: "ContextEnds", check: checkContextEnds},
		{name: "CloseGivesBack", check: checkCloseGivesBack},
		{name: "Closed", check: checkClosed},
	}

	for _, each := range checks {
		t.Run(each.name, func(t *testing.T) {
			t.Parallel()
			each.check(t, server{
				open:        open,
				destination: "queuetest-" + rand.Text(),
			})
		})
	}
}

// server is what each check gets: the server under test and a destination that
// no other check uses.
type server struct {
	open        Open
	destination string
}

// connect opens a queue and closes it when the test ends.
//
//nolint:ireturn // The checks run against the port.
func (s server) connect(t *testing.T) ocppqueue.Queue {
	t.Helper()

	queue := s.open(t)

	t.Cleanup(func() {
		closeQueue(t, queue)
	})

	return queue
}

// publish puts a message on the destination of the check.
func (s server) publish(
	t *testing.T,
	queue ocppqueue.Queue,
	key, body string,
) {
	t.Helper()

	err := queue.Publish(t.Context(), s.destination, message(key, body))
	expectOK(t, publish, err)
}

// receive takes the next message of the destination of the check.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func (s server) receive(
	t *testing.T,
	queue ocppqueue.Queue,
) ocppqueue.Delivery {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	delivery, err := queue.Receive(ctx, s.destination)
	if err != nil {
		t.Fatalf("%s: %v", receive, err)
	}

	return delivery
}

// expect takes the next message, checks its body and ends it with Ack.
func (s server) expect(t *testing.T, queue ocppqueue.Queue, want string) {
	t.Helper()

	delivery := s.receive(t, queue)
	expectBody(t, delivery, want)
	ack(t, delivery)
}

// expectNone checks that no message of the destination is free.
func (s server) expectNone(t *testing.T, queue ocppqueue.Queue) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), quietTime)
	defer cancel()

	delivery, err := queue.Receive(ctx, s.destination)
	if err == nil {
		t.Errorf("Receive: got %s, want no message", delivery.Message().Body)
		release(t, delivery)

		return
	}

	expectError(t, "Receive with no message", err, context.DeadlineExceeded)
}

func checkDelivers(t *testing.T, server server) {
	t.Helper()

	sender, receiver := server.connect(t), server.connect(t)
	sent := message(key, body)

	err := sender.Publish(t.Context(), server.destination, sent)
	expectOK(t, publish, err)

	// The queue keeps a copy, so the caller can use its slice again.
	clear(sent.Body)

	delivery := server.receive(t, receiver)

	expectMessage(t, delivery, message(key, body))
	ack(t, delivery)
	server.expectNone(t, receiver)
}

// checkDestinations: a receiver gets only the messages of its destination, and
// one key can be in work on two destinations at once.
func checkDestinations(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	other := server
	other.destination += "-other"

	other.publish(t, queue, key, second)
	server.expectNone(t, queue)
	server.publish(t, queue, key, first)

	held := server.receive(t, queue)
	expectBody(t, held, first)
	other.expect(t, queue, second)
	ack(t, held)
}

// checkAnyBytes: a key and a body can hold any byte, and a body can be empty.
func checkAnyBytes(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)

	for _, each := range []struct{ key, body string }{
		{key: "with\x00zero", body: "a\x00b:c\r\n"},
		{key: "with", body: "\xff\xfe"},
		{key: "Ünï:cødé", body: ""},
	} {
		server.publish(t, queue, each.key, each.body)

		delivery := server.receive(t, queue)

		expectMessage(t, delivery, message(each.key, each.body))
		ack(t, delivery)
	}
}

// checkOrderPerKey publishes on several keys at once and reads with several
// receivers, half of them on another connection. The messages of each key must
// arrive in order, one at a time, each with its own ID.
func checkOrderPerKey(t *testing.T, server server) {
	t.Helper()

	sender := server.connect(t)

	var publishers sync.WaitGroup

	for each := range keys {
		publishers.Go(func() {
			server.publishKey(t, sender, "cp-"+strconv.Itoa(each))
		})
	}

	got := server.drain(t, keys*perKey)

	publishers.Wait()

	want := make([]string, perKey)
	for each := range perKey {
		want[each] = strconv.Itoa(each)
	}

	for each := range keys {
		name := "cp-" + strconv.Itoa(each)
		if !slices.Equal(got[name], want) {
			t.Errorf("key %s got %v, want %v", name, got[name], want)
		}
	}
}

// publishKey publishes the numbered messages of one key in order.
func (s server) publishKey(
	t *testing.T,
	queue ocppqueue.Queue,
	key string,
) {
	t.Helper()

	for each := range perKey {
		err := queue.Publish(
			t.Context(), s.destination, message(key, strconv.Itoa(each)),
		)
		expectOK(t, publish, err)
	}
}

// drainer records what several receivers get at once.
type drainer struct {
	got    map[string][]string
	inWork map[string]bool
	seen   map[string]bool
	cancel context.CancelFunc
	t      *testing.T
	left   int
	mu     sync.Mutex
}

// drain takes count messages with several receivers at once and returns the
// bodies of each key, in the order in which they arrived.
func (s server) drain(t *testing.T, count int) map[string][]string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTime)
	defer cancel()

	state := &drainer{
		got:    map[string][]string{},
		inWork: map[string]bool{},
		seen:   map[string]bool{},
		cancel: cancel,
		t:      t,
		left:   count,
		mu:     sync.Mutex{},
	}

	var workers sync.WaitGroup

	for range receivers {
		queue := s.connect(t)

		workers.Go(func() { state.receive(ctx, queue, s.destination) })
		workers.Go(func() { state.receive(ctx, queue, s.destination) })
	}

	workers.Wait()

	if state.left != none {
		t.Fatalf("%d of %d messages never arrived", state.left, count)
	}

	return state.got
}

// receive takes messages until ctx ends.
func (d *drainer) receive(
	ctx context.Context,
	queue ocppqueue.Queue,
	destination string,
) {
	for {
		delivery, err := queue.Receive(ctx, destination)
		if err != nil {
			return
		}

		d.begin(delivery)
		time.Sleep(time.Millisecond)

		done := d.end(delivery.Message())

		expectOK(d.t, "Ack", delivery.Ack(ctx))

		if done {
			d.cancel()
		}
	}
}

// begin records that a message is in work.
func (d *drainer) begin(delivery ocppqueue.Delivery) {
	d.mu.Lock()
	defer d.mu.Unlock()

	name := delivery.Message().Key

	if d.inWork[name] {
		d.t.Errorf("two messages of %s in work", name)
	}

	if d.seen[delivery.ID()] {
		d.t.Errorf("two messages have the ID %s", delivery.ID())
	}

	d.inWork[name] = true
	d.seen[delivery.ID()] = true
}

// end records msg and reports whether every message arrived.
func (d *drainer) end(msg ocppqueue.Message) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.inWork[msg.Key] = false
	d.got[msg.Key] = append(d.got[msg.Key], string(msg.Body))
	d.left--

	return d.left == none
}

// checkOrderAcrossQueues: two connections publish on one key, one after the
// other. The messages arrive in that order.
func checkOrderAcrossQueues(t *testing.T, server server) {
	t.Helper()

	server.publish(t, server.connect(t), key, first)
	server.publish(t, server.connect(t), key, second)

	receiver := server.connect(t)
	server.expect(t, receiver, first)
	server.expect(t, receiver, second)
}

// checkOneAtATime: while a message is in work, no receiver gets the next one of
// its key.
func checkOneAtATime(t *testing.T, server server) {
	t.Helper()

	queue, other := server.connect(t), server.connect(t)
	server.publish(t, queue, key, first)

	held := server.receive(t, queue)
	server.publish(t, queue, key, second)
	server.expectNone(t, queue)
	server.expectNone(t, other)
	ack(t, held)
	server.expect(t, other, second)
}

// checkNoStarvation: many keys are in work at once. A message of one more key
// still arrives.
func checkNoStarvation(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	held := make([]ocppqueue.Delivery, none, busyKeys)

	for each := range busyKeys {
		server.publish(t, queue, "busy-"+strconv.Itoa(each), first)
		server.publish(t, queue, "busy-"+strconv.Itoa(each), second)
	}

	for range busyKeys {
		held = append(held, server.receive(t, queue))
	}

	server.publish(t, queue, key, "late")
	server.expect(t, queue, "late")

	for _, delivery := range held {
		ack(t, delivery)
	}
}

// checkReceiveWaits: a Receive that found nothing returns once a message is
// published.
func checkReceiveWaits(t *testing.T, server server) {
	t.Helper()

	receiver, sender := server.connect(t), server.connect(t)

	var waiting sync.WaitGroup

	waiting.Go(func() {
		time.Sleep(quietTime)

		err := sender.Publish(
			t.Context(), server.destination, message(key, body),
		)
		expectOK(t, publish, err)
	})

	server.expect(t, receiver, body)
	waiting.Wait()
}

func checkReleaseRedelivers(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	server.publish(t, queue, key, first)
	server.publish(t, queue, key, second)

	delivery := server.receive(t, queue)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := delivery.Release(ctx)
	expectOK(t, "Release with an ended context", err)

	again := server.receive(t, queue)
	expectBody(t, again, first)

	expectSame(t, again, delivery)

	ack(t, again)
	server.expect(t, queue, second)
}

// checkFailedAckRedelivers: an Ack that fails leaves the message on the queue.
func checkFailedAckRedelivers(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	server.publish(t, queue, key, body)

	delivery := server.receive(t, queue)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := delivery.Ack(ctx)
	expectError(t, "Ack with an ended context", err, context.Canceled)

	again := server.receive(t, queue)
	expectSame(t, again, delivery)

	ack(t, again)
}

func checkEndsOnce(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	server.publish(t, queue, key, first)
	server.publish(t, queue, "other", second)

	acked, released := server.receive(t, queue), server.receive(t, queue)
	ack(t, acked)
	release(t, released)

	for name, end := range map[string]func(context.Context) error{
		"Ack after Ack":         acked.Ack,
		"Release after Ack":     acked.Release,
		"Ack after Release":     released.Ack,
		"Release after Release": released.Release,
	} {
		err := end(t.Context())
		expectError(t, name, err, ocppqueue.ErrSettled)
	}

	server.expect(t, queue, second)
	server.expectNone(t, queue)
}

func checkInvalidMessage(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)

	_, receiveErr := queue.Receive(t.Context(), "")

	for name, err := range map[string]error{
		"Publish with no destination": queue.Publish(
			t.Context(), "", message(key, body),
		),
		"Publish with no key": queue.Publish(
			t.Context(), server.destination, message("", body),
		),
		"Receive with no destination": receiveErr,
	} {
		expectError(t, name, err, ocppqueue.ErrInvalidMessage)
	}
}

// checkContextEnds: no call works with an ended context, and none of them
// changes the queue.
func checkContextEnds(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)
	server.publish(t, queue, key, first)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, receiveErr := queue.Receive(ctx, server.destination)

	for name, err := range map[string]error{
		receive: receiveErr,
		publish: queue.Publish(
			ctx, server.destination, message(key, second),
		),
	} {
		expectError(t, name, err, context.Canceled)
	}

	server.expect(t, queue, first)
	server.expectNone(t, queue)
}

// checkCloseGivesBack: Close gives the messages in work to other receivers, at
// once.
func checkCloseGivesBack(t *testing.T, server server) {
	t.Helper()

	closing, other := server.connect(t), server.connect(t)
	server.publish(t, other, key, body)

	held := server.receive(t, closing)
	closeQueue(t, closing)

	again := server.receive(t, other)
	expectSame(t, again, held)

	err := held.Ack(t.Context())
	expectError(t, "Ack after Close", err, ocppqueue.ErrLost)

	ack(t, again)
	server.expectNone(t, other)
}

func checkClosed(t *testing.T, server server) {
	t.Helper()

	queue := server.connect(t)

	var waiting sync.WaitGroup

	waiting.Go(func() {
		ctx, cancel := context.WithTimeout(t.Context(), waitTime)
		defer cancel()

		_, err := queue.Receive(ctx, server.destination)
		expectError(t, "Receive during Close", err, ocppqueue.ErrClosed)
	})

	time.Sleep(quietTime)
	closeQueue(t, queue)
	waiting.Wait()

	_, receiveErr := queue.Receive(t.Context(), server.destination)

	for name, err := range map[string]error{
		receive: receiveErr,
		publish: queue.Publish(
			t.Context(), server.destination, message(key, body),
		),
	} {
		expectError(t, name, err, ocppqueue.ErrClosed)
	}

	closeQueue(t, queue)
}

func message(key, body string) ocppqueue.Message {
	return ocppqueue.Message{Key: key, Body: []byte(body)}
}

// expectOK checks that operation had no error.
func expectOK(t *testing.T, operation string, err error) {
	t.Helper()
	expectError(t, operation, err, nil)
}

// expectError checks that the error of operation wraps want.
func expectError(t *testing.T, operation string, err, want error) {
	t.Helper()

	if !errors.Is(err, want) {
		t.Errorf("%s: got error %v, want %v", operation, err, want)
	}
}

// expectMessage checks the whole message, and that it has an ID.
func expectMessage(
	t *testing.T,
	delivery ocppqueue.Delivery,
	want ocppqueue.Message,
) {
	t.Helper()

	got := delivery.Message()
	if got.Key != want.Key || delivery.ID() == "" {
		t.Errorf(
			"got key %q and ID %q, want key %q and an ID",
			got.Key, delivery.ID(), want.Key,
		)
	}

	expectBody(t, delivery, string(want.Body))
}

// expectSame checks that again is the message of earlier.
func expectSame(t *testing.T, again, earlier ocppqueue.Delivery) {
	t.Helper()

	if again.ID() != earlier.ID() {
		t.Errorf("got ID %s, want %s again", again.ID(), earlier.ID())
	}
}

func expectBody(t *testing.T, delivery ocppqueue.Delivery, want string) {
	t.Helper()

	got := string(delivery.Message().Body)
	if got != want {
		t.Errorf("got body %q, want %q", got, want)
	}
}

func ack(t *testing.T, delivery ocppqueue.Delivery) {
	t.Helper()

	err := delivery.Ack(t.Context())
	expectOK(t, "Ack", err)
}

func release(t *testing.T, delivery ocppqueue.Delivery) {
	t.Helper()

	err := delivery.Release(t.Context())
	expectOK(t, "Release", err)
}

func closeQueue(t *testing.T, queue ocppqueue.Queue) {
	t.Helper()

	err := queue.Close()
	expectOK(t, "Close", err)
}
