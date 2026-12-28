//go:build !functional && !integration

package driver_test

import (
	"context"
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
