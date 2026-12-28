//go:build !unit && !functional

package driver_test

import (
	"context"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/driver"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// startTime bounds the start of the server, with the download of its image.
const startTime = 2 * time.Minute

// TestOpen: Open returns a queue that works.
func TestOpen(t *testing.T) {
	t.Parallel()

	if os.Getenv("TESTDB_REQUIRE_DOCKER") == "" {
		skipWithoutDocker(t)
	}

	ctx, cancel := context.WithTimeout(t.Context(), startTime)
	defer cancel()

	server, err := testcontainers.Run(
		ctx, "valkey/valkey:9",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")),
	)
	testcontainers.CleanupContainer(t, server)

	if err != nil {
		t.Fatalf("start the server: %v", err)
	}

	address, err := server.Endpoint(ctx, "redis")
	if err != nil {
		t.Fatalf("address: %v", err)
	}

	queue, err := driver.Open(ctx, address)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	err = queue.Publish(ctx, "core", ocppqueue.Message{Key: "cp-1", Body: nil})
	if err != nil {
		t.Errorf("Publish: %v", err)
	}

	err = queue.Close()
	if err != nil {
		t.Errorf("Close: %v", err)
	}
}

// skipWithoutDocker skips a test that has no Docker for Linux containers. The
// Windows runners of GitHub have a Docker that runs Windows containers only.
func skipWithoutDocker(t *testing.T) {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("the image of the server needs Linux containers")
	}

	testcontainers.SkipIfProviderIsNotHealthy(t)
}
