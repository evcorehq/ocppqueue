//go:build !functional && !integration

package driver_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/evcorehq/ocppqueue/driver"
)

// The operator of the program chooses the queue server with one setting.
//
//nolint:testableexamples // It needs a server.
func ExampleOpen() {
	ctx := context.Background()

	queue, err := driver.Open(ctx, "redis://localhost:6379/0")
	if err != nil {
		fmt.Println(err)

		return
	}

	err = queue.Close()
	if err != nil {
		fmt.Println(err)
	}
}

// Find a wrong setting at the start of the program.
func ExampleErrUnknownScheme() {
	_, err := driver.Open(context.Background(), "amqp://localhost:5672")

	fmt.Println(errors.Is(err, driver.ErrUnknownScheme))
	fmt.Println(err)

	// Output:
	// true
	// open the queue: unknown queue scheme, use redis://, rediss:// or unix://
}
