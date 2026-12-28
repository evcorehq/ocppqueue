//go:build !functional && !integration

package memory_test

import (
	"context"
	"fmt"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
)

// One process runs both sides: each side opens its own queue on one broker.
func Example() {
	broker := memory.NewBroker()
	gateway, core := broker.Open(), broker.Open()
	ctx := context.Background()

	err := gateway.Publish(ctx, "core", ocppqueue.Message{
		Key:  "default/cs001",
		Body: []byte("frame"),
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	delivery, err := core.Receive(ctx, "core")
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Printf("%s: %s\n", delivery.Message().Key, delivery.Message().Body)

	err = delivery.Ack(ctx)
	if err != nil {
		fmt.Println(err)
	}

	// Output: default/cs001: frame
}
