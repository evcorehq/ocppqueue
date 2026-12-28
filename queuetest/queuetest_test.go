//go:build !functional && !integration

package queuetest_test

import (
	"testing"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/memory"
	"github.com/evcorehq/ocppqueue/queuetest"
)

// TestRun runs the checks on the in-memory driver.
func TestRun(t *testing.T) {
	t.Parallel()

	broker := memory.NewBroker()

	queuetest.Run(t, func(*testing.T) ocppqueue.Queue {
		return broker.Open()
	})
}
