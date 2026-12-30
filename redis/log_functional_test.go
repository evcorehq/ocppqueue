//go:build !unit && !integration

package redis_test

import (
	"bytes"
	"os"
	"os/exec"
	"testing"

	"github.com/evcorehq/ocppqueue/redis"
)

// inChild makes the test run its body in a program of its own.
const inChild = "OCPPQUEUE_LOG_CHILD"

// program is the index of the name of this program.
const program = 0

// closedPort is an address with no server.
const closedPort = "redis://127.0.0.1:1/0"

// TestOpen_writesNoLog: the driver returns its errors. It writes nothing on the
// standard error of the program, where the gateway and the core log JSON.
func TestOpen_writesNoLog(t *testing.T) {
	t.Parallel()

	if os.Getenv(inChild) != "" {
		_, err := redis.Open(t.Context(), closedPort)
		if err == nil {
			t.Error("connected to a closed port")
		}

		return
	}

	//nolint:gosec // The program is this test.
	child := exec.CommandContext(
		t.Context(), os.Args[program], "-test.run=^"+t.Name()+"$",
	)

	child.Env = append(os.Environ(), inChild+"=1")

	var stderr bytes.Buffer

	child.Stderr = &stderr

	err := child.Run()
	if err != nil {
		t.Fatal(err)
	}

	if text := stderr.String(); text != "" {
		t.Errorf("the driver wrote on standard error: %s", text)
	}
}
