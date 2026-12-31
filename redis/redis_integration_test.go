//go:build !unit && !functional

package redis

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/queuetest"
	client "github.com/redis/go-redis/v9"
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
	// pauseTime is how long testHangs stops the server. A call must end within
	// half of it.
	pauseTime = 4 * time.Second
	halves    = 2
	// requireDocker is the variable that makes a missing Docker a failure, as
	// in the other repositories of the engine.
	requireDocker = "TESTDB_REQUIRE_DOCKER"

	key    = "default/cp-1"
	first  = "first"
	second = "second"
	core   = "core"

	ack       = "Ack"
	published = "Publish"
	ackFailed = "Ack: %v"

	receiveScript = "receive.lua"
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

// TestOwnServer runs the tests that change the whole server. Each has its own.
func TestOwnServer(t *testing.T) {
	t.Parallel()

	for _, image := range []string{"redis:8", "valkey/valkey:9"} {
		t.Run("Stalls/"+image, func(t *testing.T) {
			t.Parallel()
			testStalls(t, image)
		})

		for name, test := range map[string]func(*testing.T, string){
			"FullMemory": testFullMemory,
			"Hangs":      testHangs,
		} {
			t.Run(name+"/"+image, func(t *testing.T) {
				t.Parallel()
				test(t, start(t, image))
			})
		}
	}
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
		"ClosesMany":     testClosesMany,
		"ServerReplies":  testServerReplies,
		"Signals":        testSignals,
		"RunsTwice":      testRunsTwice,
		"LostReceive":    testLostReceive,
		"LostReply":      testLostReply,
		"Tokens":         testTokens,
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

	_, address := startServer(t, image)

	return address
}

// startServer runs a server and returns it with its address.
//
//nolint:ireturn // testcontainers has no other type for a stopped start.
func startServer(
	t *testing.T,
	image string,
) (testcontainers.Container, string) {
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

	return server, address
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

// noError ends the test when a step failed.
func noError(t *testing.T, step string, err error) {
	t.Helper()

	if err != nil {
		t.Fatalf("%s: %v", step, err)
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

// testLeavesNothing: after the last Ack only the counter and the last steps are
// left, and they have an end time.
func testLeavesNothing(t *testing.T, address string) {
	t.Helper()

	queue := connect(t, address, usual())
	name := t.Name()

	publish(t, queue, name, "only")

	noError(t, "Release",
		receive(t, queue, name, waitTime).Release(t.Context()))
	checkEndTimes(t, queue, name)

	noError(t, ack, receive(t, queue, name, waitTime).Ack(t.Context()))
	checkEndTimes(t, queue, name)

	left, err := queue.client.Exists(t.Context(), keysOf(name)...).Result()
	noError(t, "Exists", err)

	const counterAndDone = 2
	if left != counterAndDone {
		t.Errorf("%d keys are left", left)
	}
}

// checkEndTimes: every key of the destination that exists has an end time, so
// the server deletes them together.
func checkEndTimes(t *testing.T, queue *Queue, name string) {
	t.Helper()

	// The server answers this for a key without an end time.
	const forEver = -1

	for _, each := range keysOf(name) {
		left, err := queue.client.TTL(t.Context(), each).Result()
		noError(t, "TTL", err)

		if left == forEver {
			t.Errorf("%s has no end time", each)
		}
	}
}

// testSignals: a waiting receiver gets a message without a poll, after a
// Publish, a Release and an Ack.
func testSignals(t *testing.T, address string) {
	t.Helper()

	times := usual()
	times.poll = keepTime
	sender := connect(t, address, times)
	receiver, other := connect(t, address, times), connect(t, address, times)
	name := t.Name()

	// Both queues listen to the signals of the destination from here on.
	if receive(t, receiver, name, quietTime) != nil ||
		receive(t, other, name, quietTime) != nil {
		t.Fatal("got a message from an empty destination")
	}

	time.AfterFunc(quietTime, func() { publish(t, sender, name, first) })

	published := mustReceive(t, receiver, name)

	time.AfterFunc(quietTime, func() { _ = published.Release(t.Context()) })

	released := mustReceive(t, other, name)

	publish(t, sender, name, second)
	time.AfterFunc(quietTime, func() { _ = released.Ack(t.Context()) })

	noError(t, ack, mustReceive(t, receiver, name).Ack(t.Context()))
}

// mustReceive takes the next message and ends the test when none arrives.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func mustReceive(
	t *testing.T,
	queue *Queue,
	from string,
) ocppqueue.Delivery {
	t.Helper()

	delivery := receive(t, queue, from, waitTime)
	if delivery == nil {
		t.Fatal("no message arrived")
	}

	return delivery
}

// testRunsTwice: the client sends a script again when it lost the reply. The
// second run changes nothing and gives the same answer.
func testRunsTwice(t *testing.T, address string) {
	t.Helper()

	queue := connect(t, address, usual())
	name := t.Name()
	store := func() error {
		return queue.scripts.publish.Run(
			t.Context(), queue.client, keysOf(name), encodeKey(key), "ID",
			first, keepTime.Milliseconds(), channelOf(name),
			doneTime.Milliseconds(),
		).Err()
	}

	noError(t, "publish.lua", store())
	noError(t, "publish.lua again", store())

	held, isOurs := receive(t, queue, name, waitTime).(*delivery)
	if !isOurs {
		t.Fatal("got no message")
	}

	number := held.message.number

	noError(t, "finish.lua", queue.finish(t.Context(), held, number))
	noError(t, "finish.lua again", queue.finish(t.Context(), held, number))

	if receive(t, queue, name, quietTime) != nil {
		t.Error("the message was stored twice")
	}
}

// testFullMemory: the queue renews its leases also when the memory of the
// server is full.
func testFullMemory(t *testing.T, address string) {
	t.Helper()

	times := timing{lease: shortLease, poll: quietTime, keep: keepTime}
	alive := connect(t, address, times)

	publish(t, alive, key, first)

	held := receive(t, alive, key, waitTime)

	noError(t, "ConfigSet", alive.client.ConfigSet(
		t.Context(), "maxmemory", "1",
	).Err())

	other := connect(t, address, times)
	if receive(t, other, key, severalLeases) != nil {
		t.Error("another receiver got a message that is in work")
	}

	noError(t, ack, held.Ack(t.Context()))
}

// testLostReceive: the server gave a message to a Receive that has given up. No
// receiver died, so the message arrives again before its lease ends.
func testLostReceive(t *testing.T, address string) {
	t.Helper()

	const token = "lost"

	queue := connect(t, address, usual())
	name := t.Name()

	publish(t, queue, name, first)
	queue.lose(name, token)

	noError(t, receiveScript, queue.scripts.receive.Run(
		t.Context(), queue.client, keysOf(name), token,
		leaseTime.Milliseconds(), keepTime.Milliseconds(),
	).Err())

	noError(t, ack, mustReceive(t, queue, name).Ack(t.Context()))
	checkEndTimes(t, queue, name)
}

// testLostReply: the client lost the reply of a Receive and sent the script
// again. It gets the same message, not the next one, so no station waits.
func testLostReply(t *testing.T, address string) {
	t.Helper()

	const token = "again"

	queue := connect(t, address, usual())
	name := t.Name()

	publish(t, queue, name, first)
	publish(t, queue, name, second)

	receive := func() []any {
		reply, err := queue.scripts.receive.Run(
			t.Context(), queue.client, keysOf(name), token,
			leaseTime.Milliseconds(), keepTime.Milliseconds(),
		).Slice()
		noError(t, receiveScript, err)

		return reply
	}

	before, after := receive(), receive()
	if !reflect.DeepEqual(before, after) {
		t.Errorf("the second reply is %q, want %q", after, before)
	}
}

// testStalls: the server stops and goes on, as after a slow disk. Its buffer
// still holds the commands of the calls that gave up. Every message arrives
// soon after, because no receiver died.
func testStalls(t *testing.T, image string) {
	t.Helper()

	const (
		stations = 8
		stall    = 8 * time.Second
		soon     = 5 * time.Second
	)

	server, address := startServer(t, image)
	sender, reader := connect(t, address, usual()), connect(t, address, usual())
	arrived := make(chan string, stations)

	for range stations {
		go receiveAll(t, reader, arrived)
	}

	// A round before the pause, so that the connections are open.
	for number := range stations {
		go publishAgain(t, sender, strconv.Itoa(number))
	}

	for range stations {
		<-arrived
	}

	docker(t, "pause", server)

	for number := range stations {
		go publishAgain(t, sender, strconv.Itoa(number))
	}

	time.Sleep(stall)
	docker(t, "unpause", server)

	limit := time.After(soon)
	waiting := map[string]struct{}{}

	for len(waiting) < stations {
		select {
		case station := <-arrived:
			waiting[station] = struct{}{}
		case <-limit:
			t.Fatalf("%d of %d messages arrived", len(waiting), stations)
		}
	}
}

// docker runs docker pause or docker unpause on the container.
func docker(t *testing.T, verb string, server testcontainers.Container) {
	t.Helper()

	//nolint:gosec // The test names the command.
	out, err := exec.CommandContext(
		t.Context(), "docker", verb, server.GetContainerID(),
	).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v: %s", verb, err, out)
	}
}

// receiveAll sends the key of each message to arrived until the test ends.
func receiveAll(t *testing.T, queue *Queue, arrived chan<- string) {
	t.Helper()

	for t.Context().Err() == nil {
		delivery, err := queue.Receive(t.Context(), core)
		if err != nil {
			time.Sleep(quietTime)

			continue
		}

		_ = delivery.Ack(t.Context())

		arrived <- delivery.Message().Key
	}
}

// publishAgain sends one message for station, again after an error.
func publishAgain(t *testing.T, queue *Queue, station string) {
	t.Helper()

	for t.Context().Err() == nil {
		err := queue.Publish(
			t.Context(), core, ocppqueue.Message{Key: station, Body: nil},
		)
		if err == nil {
			return
		}

		time.Sleep(quietTime)
	}
}

// testHangs: when the server does not answer, a call ends with its context, and
// Close ends too.
func testHangs(t *testing.T, address string) {
	t.Helper()

	queue, err := openWith(t.Context(), address, usual())
	noError(t, "open", err)

	noError(t, "ClientPause", queue.client.ClientPause(
		t.Context(), pauseTime,
	).Err())

	for name, call := range map[string]func(context.Context) error{
		published: func(ctx context.Context) error {
			return queue.Publish(
				ctx, key, ocppqueue.Message{Key: key, Body: nil},
			)
		},
		"Receive": func(ctx context.Context) error {
			_, err := queue.Receive(ctx, key)

			return err
		},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), quietTime)
		begin := time.Now()
		err := call(ctx)

		cancel()

		if err == nil || time.Since(begin) > pauseTime/halves {
			t.Errorf("%s: %v after %v", name, err, time.Since(begin))
		}
	}

	begin := time.Now()

	err = queue.Close()
	if !errors.Is(err, errSilent) || time.Since(begin) > pauseTime {
		t.Errorf("Close: %v after %v", err, time.Since(begin))
	}
}

// slowNet makes each call to the server take some time, as a distant network
// does.
type slowNet struct {
	delay time.Duration
}

func (slowNet) DialHook(next client.DialHook) client.DialHook { return next }

func (s slowNet) ProcessHook(next client.ProcessHook) client.ProcessHook {
	return func(ctx context.Context, command client.Cmder) error {
		time.Sleep(s.delay)

		return next(ctx, command)
	}
}

func (slowNet) ProcessPipelineHook(
	next client.ProcessPipelineHook,
) client.ProcessPipelineHook {
	return next
}

// testClosesMany: Close gives back every message in work, also when one call
// after the other would take longer than closeLimit.
func testClosesMany(t *testing.T, address string) {
	t.Helper()

	const (
		delay    = 10 * time.Millisecond
		messages = int(closeLimit/delay) + 1
	)

	queue, err := openWith(t.Context(), address, usual())
	noError(t, "open", err)

	name := t.Name()

	for index := range messages {
		noError(t, published, queue.Publish(t.Context(), name,
			ocppqueue.Message{Key: strconv.Itoa(index), Body: nil},
		))
		receive(t, queue, name, waitTime)
	}

	queue.client.AddHook(slowNet{delay: delay})
	noError(t, "Close", queue.Close())

	other := connect(t, address, usual())

	for range messages {
		if receive(t, other, name, waitTime) == nil {
			t.Fatal("a message did not come back")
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
		published: queue.Publish(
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

// testTokens: the token of a message is gone when the work on it ends, for
// each way to end it, and no script reads all the messages in work.
func testTokens(t *testing.T, address string) {
	t.Helper()

	times := usual()
	times.lease = shortLease

	queue := connect(t, address, times)
	name := t.Name()
	wantTokens := func(step string, want int64) {
		t.Helper()

		got, err := queue.client.HLen(t.Context(), tokensOf(name)).Result()
		noError(t, "HLen", err)

		if got != want {
			t.Errorf("%s: %d tokens, want %d", step, got, want)
		}
	}

	const none, one = 0, 1

	publish(t, queue, name, first)

	held := mustReceive(t, queue, name)

	wantTokens("in work", one)
	noError(t, "Release", held.Release(t.Context()))

	wantTokens("after Release", none)
	noError(t, ack, mustReceive(t, queue, name).Ack(t.Context()))
	wantTokens("after Ack", none)

	// A receiver that died: nobody renews this token.
	publish(t, queue, name, second)
	noError(t, receiveScript, queue.scripts.receive.Run(
		t.Context(), queue.client, keysOf(name), "dead",
		shortLease.Milliseconds(), keepTime.Milliseconds(),
	).Err())

	time.Sleep(severalLeases)

	held = mustReceive(t, queue, name)

	wantTokens("after the end of a lease", one)
	noError(t, ack, held.Ack(t.Context()))

	calls, err := queue.client.Info(t.Context(), "commandstats").Result()
	noError(t, "Info", err)

	if strings.Contains(calls, "cmdstat_hgetall") {
		t.Error("a script reads a whole hash")
	}
}

// tokensOf returns the name of the last key of keysOf.
func tokensOf(destination string) string {
	return channelOf(destination) + ":tokens"
}
