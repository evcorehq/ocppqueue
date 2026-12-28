//go:build !functional && !integration

package ocppqueue_test

import (
	"context"
	"errors"
	"fmt"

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
