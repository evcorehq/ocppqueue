//go:build !unit && !functional

package redis

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/evcorehq/ocppqueue"
)

// destination is the destination of the benchmark.
const destination = "benchmark"

// BenchmarkQueue moves one message of 200 bytes through the queue: Publish,
// Receive and Ack, alone and beside many messages in work. REDIS_URL names the
// server.
func BenchmarkQueue(b *testing.B) {
	address := os.Getenv("REDIS_URL")
	if address == "" {
		b.Skip("REDIS_URL is not set")
	}

	queue, err := Open(b.Context(), address)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}

	defer func() { _ = queue.Close() }()

	const none, many = 0, 1_000

	for _, held := range []int{none, many} {
		b.Run("InWork="+strconv.Itoa(held), func(b *testing.B) {
			benchmarkMove(b, queue, held)
		})
	}
}

// benchmarkMove measures move while the server holds other messages in work.
// Their number must not change the time.
func benchmarkMove(b *testing.B, queue *Queue, held int) {
	b.Helper()

	const (
		size    = 200
		next    = 1
		decimal = 10
	)

	var number atomic.Int64

	body := make([]byte, size)

	hold(b, queue, held)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(loop *testing.PB) {
		for loop.Next() {
			key := "cp-" + strconv.FormatInt(number.Add(next), decimal)

			err := move(
				b.Context(), queue, ocppqueue.Message{Key: key, Body: body},
			)
			if err != nil {
				b.Error(err)
			}
		}
	})
}

// hold takes count messages and keeps them in work until the benchmark ends.
func hold(b *testing.B, queue *Queue, count int) {
	b.Helper()

	for i := range count {
		msg := ocppqueue.Message{Key: "held-" + strconv.Itoa(i), Body: nil}

		err := queue.Publish(b.Context(), destination, msg)
		if err != nil {
			b.Fatalf("Publish: %v", err)
		}

		delivery, err := queue.Receive(b.Context(), destination)
		if err != nil {
			b.Fatalf("Receive: %v", err)
		}

		b.Cleanup(func() { _ = delivery.Ack(context.Background()) })
	}
}

// move publishes msg, takes a message and removes it.
func move(ctx context.Context, queue *Queue, msg ocppqueue.Message) error {
	err := queue.Publish(ctx, destination, msg)
	if err != nil {
		return err
	}

	delivery, err := queue.Receive(ctx, destination)
	if err != nil {
		return err
	}

	return delivery.Ack(ctx) //nolint:wrapcheck // The benchmark prints it.
}
