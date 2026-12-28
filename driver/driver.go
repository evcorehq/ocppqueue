// Package driver opens the queue that a URL names.
//
// The scheme of the URL selects the driver:
//
//	redis://localhost:6379/0    Redis or Valkey
//	rediss://localhost:6379/0   Redis or Valkey, with TLS
//	unix:///run/redis.sock      Redis or Valkey, on a Unix socket
//
// A program that uses this package lets its operator choose the queue server
// with one setting.
package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/redis"
)

// ErrUnknownScheme reports a URL whose scheme names no driver.
var ErrUnknownScheme = errors.New(
	"unknown queue scheme, use redis://, rediss:// or unix://",
)

// Open connects to the queue server at address. An address with another scheme
// gives an error that wraps [ErrUnknownScheme].
//
//nolint:ireturn // The caller does not know the driver.
func Open(ctx context.Context, address string) (ocppqueue.Queue, error) {
	scheme, _, _ := strings.Cut(address, "://")

	switch strings.ToLower(scheme) {
	case "redis", "rediss", "unix":
		queue, err := redis.Open(ctx, address)
		if err != nil {
			return nil, fmt.Errorf("open the queue: %w", err)
		}

		return queue, nil
	default:
		// The address can hold a password, so the error does not repeat it.
		return nil, fmt.Errorf("open the queue: %w", ErrUnknownScheme)
	}
}
