//go:build !functional && !integration

package redis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// openTimeout is the longest that a call of Open may take.
const openTimeout = 10 * time.Second

// TestOpenErrors: Open reports a wrong address and a server that does not
// answer. No error shows a part of the password.
func TestOpenErrors(t *testing.T) {
	t.Parallel()

	for name, address := range map[string]string{
		"not a URL":    "redis://:secret@local host:6379/0",
		"wrong scheme": "http://:secret@localhost:6379",
		"no server":    "redis://:secret@127.0.0.1:1/0",
		// A / or a ? that is not escaped ends the host.
		"slash":               "redis://:secret/rest@127.0.0.1:1/0",
		"slash, rest":         "redis://:/secret@127.0.0.1:1/0",
		"slash, number":       "redis://:7/rest@127.0.0.1:1/0",
		"question mark, rest": "redis://ocpp:7?secret@127.0.0.1:1/0",
		"number sign":         "redis://ocpp:7#secret@127.0.0.1:1/0",
		"socket, slash":       "unix://:/secret@/tmp/none.sock",
		"socket, rest":        "unix://ocpp:7/secret@/tmp/none.sock",
		"socket, options":     "unix://ocpp:7/secret?db=rest@/tmp/none.sock",
		"socket, option":      "unix://ocpp:7/secret?client_name=x@/tmp/no",
		"socket, number sign": "unix://ocpp:7/rest#secret@/tmp/none.sock",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), openTimeout)
			defer cancel()

			_, err := Open(ctx, address)
			if err == nil || strings.Contains(err.Error(), "secret") ||
				strings.Contains(err.Error(), "rest") {
				t.Errorf("got %v, want an error without the password", err)
			}
		})
	}
}

// TestOpen_socketPath: an @ in the path of a socket is allowed when it is
// escaped, and the error of the connection names the path.
func TestOpen_socketPath(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), openTimeout)
	defer cancel()

	_, err := Open(ctx, "unix://ocpp:secret@/tmp/a dir/no%40ne.sock")
	if err == nil || !strings.Contains(err.Error(), "/tmp/a dir/no@ne.sock") ||
		strings.Contains(err.Error(), "secret") {
		t.Errorf("got %v, want an error with the path only", err)
	}
}

func TestParse(t *testing.T) {
	t.Parallel()

	got, err := parse(encodeKey("a:b") + ":0000000000000007:ID:x:y")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	if got.msg.Key != "a:b" || string(got.msg.Body) != "x:y" ||
		got.number != "0000000000000007" || got.id != "ID" {
		t.Errorf("got %+v", got)
	}
}

// TestReadReplyErrors: a reply that receive.lua never writes is an error.
func TestReadReplyErrors(t *testing.T) {
	t.Parallel()

	const text, ready = "61:1:ID:x", int64(0)

	for name, reply := range map[string][]any{
		"one field":     {text},
		"other types":   {ready, text},
		"missing parts": {"61:1", ready},
		"key not hex":   {"zz:1:ID:x", ready},
	} {
		_, _, err := readReply(reply)
		if !errors.Is(err, errStored) {
			t.Errorf("%s: got %v, want errStored", name, err)
		}
	}
}

// TestKeysOf: the keys of a destination share one hash tag, so a cluster keeps
// them on one node.
func TestKeysOf(t *testing.T) {
	t.Parallel()

	got := keysOf("core")
	want := []string{
		"ocppqueue:{core}:messages",
		"ocppqueue:{core}:ready",
		"ocppqueue:{core}:work",
		"ocppqueue:{core}:holders",
		"ocppqueue:{core}:counter",
		"ocppqueue:{core}:done",
		"ocppqueue:{core}:tokens",
	}

	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
