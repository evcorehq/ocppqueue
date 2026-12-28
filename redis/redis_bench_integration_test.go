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

// BenchmarkQueue moves one message of 200 bytes through the queue: Publish,
// Receive and Ack. REDIS_URL names the server.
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

	const (
		size    = 200
		next    = 1
		decimal = 10
	)

	var number atomic.Int64

	body := make([]byte, size)

	b.ReportAllocs()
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

// move publishes msg, takes a message and removes it.
func move(ctx context.Context, queue *Queue, msg ocppqueue.Message) error {
	err := queue.Publish(ctx, "benchmark", msg)
	if err != nil {
		return err
	}

	delivery, err := queue.Receive(ctx, "benchmark")
	if err != nil {
		return err
	}

	return delivery.Ack(ctx) //nolint:wrapcheck // The benchmark prints it.
}
