//go:build !functional && !integration

package ocppqueue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
)

// The receiver could not do its work, so it gives the message back. The message
// arrives again with the same ID, before the later one of its key.
func ExampleDelivery_release() {
	var queue ocppqueue.Queue = memory.NewBroker().Open()

	ctx := context.Background()

	for _, body := range []string{"BootNotification", "Heartbeat"} {
		err := queue.Publish(ctx, "core", ocppqueue.Message{
			Key:  "default/cs001",
			Body: []byte(body),
		})
		if err != nil {
			fmt.Println(err)

			return
		}
	}

	failed, err := queue.Receive(ctx, "core")
	if err != nil {
		fmt.Println(err)

		return
	}

	err = failed.Release(ctx)
	if err != nil {
		fmt.Println(err)

		return
	}

	again, err := queue.Receive(ctx, "core")
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Printf("%s, same ID: %t\n",
		again.Message().Body, again.ID() == failed.ID())

	// Output: BootNotification, same ID: true
}

// A queue takes no message without a key.
func ExampleErrInvalidMessage() {
	queue := memory.NewBroker().Open()

	err := queue.Publish(context.Background(), "core", ocppqueue.Message{
		Key:  "",
		Body: []byte("frame"),
	})

	fmt.Println(errors.Is(err, ocppqueue.ErrInvalidMessage))
	fmt.Println(err)

	// Output:
	// true
	// memory publish: invalid queue message: empty key
}

// Two workers share the destination "core". The messages of one station stay in
// order, because a worker gets the next one only after the Ack of the one
// before.
func ExampleQueue() {
	broker := memory.NewBroker()
	ctx, stop := context.WithCancel(context.Background())
	frames := []string{"BootNotification", "StatusNotification", "Heartbeat"}

	var (
		queue   ocppqueue.Queue = broker.Open()
		handled                 = make(chan string)
		workers sync.WaitGroup
	)

	for _, frame := range frames {
		err := queue.Publish(ctx, "core", ocppqueue.Message{
			Key: "default/cs001", Body: []byte(frame),
		})
		if err != nil {
			fmt.Println(err)
		}
	}

	for range 2 {
		workers.Go(func() {
			for {
				delivery, err := queue.Receive(ctx, "core")
				if err != nil {
					return // ctx ended
				}

				handled <- string(delivery.Message().Body)

				// The work is done, so Ack it also when ctx has ended.
				err = delivery.Ack(context.WithoutCancel(ctx))
				if err != nil {
					// The message arrives again. The next worker sees the
					// same ID.
					fmt.Println(err)
				}
			}
		})
	}

	for range frames {
		fmt.Println(<-handled)
	}

	stop()
	workers.Wait()

	// Output:
	// BootNotification
	// StatusNotification
	// Heartbeat
}
