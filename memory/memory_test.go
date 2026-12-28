//go:build !functional && !integration

package memory_test

import (
	"testing"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
	"github.com/evcorehq/ocppqueue/queuetest"
)

// TestQueue checks the rules of package ocppqueue on the in-memory driver.
func TestQueue(t *testing.T) {
	t.Parallel()

	broker := memory.NewBroker()

	queuetest.Run(t, func(*testing.T) ocppqueue.Queue {
		return broker.Open()
	})
}
