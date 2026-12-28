//go:build !functional && !integration

package redis_test

import (
	"context"
	"fmt"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/redis"
)

// Open connects to a server and checks that it answers.
//
//nolint:testableexamples // It needs a server.
func ExampleOpen() {
	ctx := context.Background()

	queue, err := redis.Open(ctx, "redis://localhost:6379/0")
	if err != nil {
		fmt.Println(err)

		return
	}

	err = queue.Publish(ctx, "core", ocppqueue.Message{
		Key:  "default/cs001",
		Body: []byte("frame"),
	})
	if err != nil {
		fmt.Println(err)
	}

	err = queue.Close()
	if err != nil {
		fmt.Println(err)
	}
}
