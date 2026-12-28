//go:build !functional && !integration

package driver_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/evcorehq/ocppqueue/driver"
)

// openTimeout is the longest that a call of Open may take.
const openTimeout = 10 * time.Second

// TestOpenUnknownScheme: a scheme without a driver is an error, and the error
// does not show the password.
func TestOpenUnknownScheme(t *testing.T) {
	t.Parallel()

	for _, address := range []string{
		"", "localhost:6379", "postgres://user:secret@localhost/ocpp",
	} {
		_, err := driver.Open(t.Context(), address)
		if !errors.Is(err, driver.ErrUnknownScheme) {
			t.Errorf("Open(%q): got %v, want ErrUnknownScheme", address, err)
		}

		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("Open(%q): the error shows the password", address)
		}
	}
}

// TestOpenRedis: each scheme selects the Redis driver, in any case. No server
// listens on the port.
func TestOpenRedis(t *testing.T) {
	t.Parallel()

	for _, address := range []string{
		"redis://127.0.0.1:1", "rediss://127.0.0.1:1", "REDIS://127.0.0.1:1",
		"unix:///no/queue.sock",
	} {
		t.Run(address, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), openTimeout)
			defer cancel()

			_, err := driver.Open(ctx, address)
			if err == nil || !strings.Contains(err.Error(), "redis: connect") {
				t.Errorf("got %v, want an error of the Redis driver", err)
			}
		})
	}
}
