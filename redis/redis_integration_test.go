//go:build !unit && !functional

package redis

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/queuetest"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// startTime bounds the start of a server, with the download of its image.
	startTime = 2 * time.Minute
	// waitTime bounds every call that must succeed.
	waitTime = 10 * time.Second
	// quietTime is how long a call that must find nothing waits.
	quietTime = 200 * time.Millisecond
	// shortLease lets a test wait for the end of a lease.
	shortLease = 600 * time.Millisecond
	// severalLeases is a time in which a lease would end more than once.
	severalLeases = 4 * shortLease
	// requireDocker is the variable that makes a missing Docker a failure, as
	// in the other repositories of the engine.
	requireDocker = "TESTDB_REQUIRE_DOCKER"

	key    = "default/cp-1"
	first  = "first"
	second = "second"

	ackFailed = "Ack: %v"
)

// TestRedis runs every test on Redis.
func TestRedis(t *testing.T) {
	t.Parallel()
	testServer(t, "redis:8")
}

// TestValkey runs every test on Valkey.
func TestValkey(t *testing.T) {
	t.Parallel()
	testServer(t, "valkey/valkey:9")
}

func testServer(t *testing.T, image string) {
	t.Helper()

	address := start(t, image)

	for name, test := range map[string]func(*testing.T, string){
		"Rules":          testRules,
		"DeadReceiver":   testDeadReceiver,
		"RenewsTheLease": testRenewsTheLease,
		"Expires":        testExpires,
		"UseKeeps":       testUseKeeps,
		"LeavesNothing":  testLeavesNothing,
		"ServerReplies":  testServerReplies,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, address)
		})
	}
}

// testRules checks the rules of package ocppqueue.
func testRules(t *testing.T, address string) {
	t.Helper()

	queuetest.Run(t, func(t *testing.T) ocppqueue.Queue {
		t.Helper()

		return connect(t, address, usual())
	})
}

// skipWithoutDocker skips a test that has no Docker for Linux containers. The
// Windows runners of GitHub have a Docker that runs Windows containers only.
func skipWithoutDocker(t *testing.T) {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("the image of the server needs Linux containers")
	}

	testcontainers.SkipIfProviderIsNotHealthy(t)
}

// start runs a server and returns its address.
func start(t *testing.T, image string) string {
	t.Helper()

	if os.Getenv(requireDocker) == "" {
		skipWithoutDocker(t)
	}

	ctx, cancel := context.WithTimeout(t.Context(), startTime)
	defer cancel()

	server, err := testcontainers.Run(
		ctx, image,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections"),
			wait.ForListeningPort("6379/tcp"),
		),
	)
	testcontainers.CleanupContainer(t, server)

	if err != nil {
		t.Fatalf("start %s: %v", image, err)
	}

	address, err := server.Endpoint(ctx, "redis")
	if err != nil {
		t.Fatalf("address of %s: %v", image, err)
	}

	return address
}

func usual() timing {
	return timing{lease: leaseTime, poll: pollTime, keep: keepTime}
}

func connect(t *testing.T, address string, times timing) *Queue {
	t.Helper()

	queue, err := openWith(t.Context(), address, times)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(func() {
		err := queue.Close()
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	return queue
}

// kill ends the queue like a crash: no lease is renewed and no message is given
// back.
func kill(t *testing.T, queue *Queue) {
	t.Helper()

	queue.mu.Lock()
	clear(queue.held)
	queue.mu.Unlock()

	err := queue.Close()
	if err != nil {
		t.Errorf("Close: %v", err)
	}
}

func publish(t *testing.T, queue *Queue, to, body string) {
	t.Helper()

	err := queue.Publish(
		t.Context(), to, ocppqueue.Message{Key: key, Body: []byte(body)},
	)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

// receive takes the next message, or returns nil when none arrives in time.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func receive(
	t *testing.T,
	queue *Queue,
	from string,
	limit time.Duration,
) ocppqueue.Delivery {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()

	delivery, err := queue.Receive(ctx, from)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil
	}

	if err != nil {
		t.Fatalf("Receive: %v", err)
	}

	return delivery
}

// testDeadReceiver: when a receiver dies, another one gets its message before
// the later ones of the key. The dead one can no longer remove it.
func testDeadReceiver(t *testing.T, address string) {
	t.Helper()

	times := timing{lease: shortLease, poll: quietTime, keep: keepTime}
	dying, other := connect(t, address, times), connect(t, address, times)
	name := t.Name()

	publish(t, other, name, first)
	publish(t, other, name, second)

	lost := receive(t, dying, name, waitTime)
	kill(t, dying)

	again := receive(t, other, name, waitTime)
	if again == nil || again.ID() != lost.ID() {
		t.Fatalf("got %v, want message %s again", again, lost.ID())
	}

	held, isOurs := lost.(*delivery)
	if !isOurs {
		t.Fatalf("got a %T, want a *delivery", lost)
	}

	err := other.finish(t.Context(), held, held.message.number)
	if !errors.Is(err, ocppqueue.ErrLost) {
		t.Errorf("Ack of the dead receiver: got %v, want ErrLost", err)
	}

	err = again.Ack(t.Context())
	if err != nil {
		t.Errorf(ackFailed, err)
	}

	last := receive(t, other, name, waitTime)
	if last == nil || string(last.Message().Body) != second {
		t.Errorf("got %v, want the second message", last)
	}
}

// testRenewsTheLease: a receiver keeps its message for longer than one lease.
func testRenewsTheLease(t *testing.T, address string) {
	t.Helper()

	times := timing{lease: shortLease, poll: quietTime, keep: keepTime}
	slow, other := connect(t, address, times), connect(t, address, times)
	name := t.Name()

	publish(t, slow, name, "work")

	held := receive(t, slow, name, waitTime)

	if got := receive(t, other, name, severalLeases); got != nil {
		t.Fatalf("another receiver got %s", got.Message().Body)
	}

	err := held.Ack(t.Context())
	if err != nil {
		t.Errorf(ackFailed, err)
	}
}

// testExpires: the server deletes a destination that nobody uses.
func testExpires(t *testing.T, address string) {
	t.Helper()

	times := usual()
	times.keep = quietTime
	queue := connect(t, address, times)
	name := t.Name()

	publish(t, queue, name, "old")
	time.Sleep(quietTime + quietTime)

	if got := receive(t, queue, name, quietTime); got != nil {
		t.Errorf("got %s, want no message", got.Message().Body)
	}
}

// testUseKeeps: a destination that has a reader keeps its messages, also when
// the reader works on one for longer than the server keeps an unused one.
func testUseKeeps(t *testing.T, address string) {
	t.Helper()

	times := timing{
		lease: shortLease,
		poll:  quietTime,
		keep:  shortLease + quietTime,
	}
	queue := connect(t, address, times)
	name := t.Name()

	publish(t, queue, name, first)
	publish(t, queue, name, second)

	held := receive(t, queue, name, waitTime)

	time.Sleep(severalLeases)

	err := held.Ack(t.Context())
	if err != nil {
		t.Fatalf(ackFailed, err)
	}

	if receive(t, queue, name, waitTime) == nil {
		t.Error("the second message is gone")
	}
}

// testLeavesNothing: after the last Ack only the counter is left, and it has an
// end time.
func testLeavesNothing(t *testing.T, address string) {
	t.Helper()

	queue := connect(t, address, usual())
	name := t.Name()

	publish(t, queue, name, "only")

	err := receive(t, queue, name, waitTime).Ack(t.Context())
	if err != nil {
		t.Fatalf(ackFailed, err)
	}

	for _, each := range keysOf(name) {
		left, err := queue.client.TTL(t.Context(), each).Result()
		if err != nil {
			t.Fatalf("TTL: %v", err)
		}

		isCounter := strings.HasSuffix(each, ":counter")
		if isCounter != (left > none) {
			t.Errorf("%s has %v left", each, left)
		}
	}
}

// testServerReplies: errors of the server and of the address reach the caller.
func testServerReplies(t *testing.T, address string) {
	t.Helper()

	queue := connect(t, address, usual())
	name := t.Name()

	publish(t, queue, name, "work")

	held := receive(t, queue, name, waitTime)

	// Another program wrote to our keys.
	for _, each := range keysOf(name) {
		err := queue.client.Set(t.Context(), each, "text", keepTime).Err()
		if err != nil {
			t.Fatalf("Set: %v", err)
		}
	}

	_, receiveErr := queue.Receive(t.Context(), name)

	for operation, err := range map[string]error{
		"Publish": queue.Publish(
			t.Context(), name, ocppqueue.Message{Key: key, Body: nil},
		),
		"Receive": receiveErr,
		"Ack":     held.Ack(t.Context()),
	} {
		if err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
			t.Errorf("%s: got %v, want the error of the server", operation, err)
		}
	}
}
