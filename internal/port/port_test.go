//go:build !functional && !integration

package port_test

import (
	"errors"
	"testing"

	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/internal/port"
)

func TestCheckMessage(t *testing.T) {
	t.Parallel()

	for _, each := range []struct {
		want             error
		name, to, forKey string
	}{
		{name: "valid", to: "core", forKey: "cp-1", want: nil},
		{
			name: "no destination", to: "", forKey: "cp-1",
			want: ocppqueue.ErrInvalidMessage,
		},
		{
			name: "no key", to: "core", forKey: "",
			want: ocppqueue.ErrInvalidMessage,
		},
	} {
		t.Run(each.name, func(t *testing.T) {
			t.Parallel()

			err := port.CheckMessage(
				each.to, ocppqueue.Message{Key: each.forKey, Body: nil},
			)
			if !errors.Is(err, each.want) {
				t.Errorf("got %v, want %v", err, each.want)
			}
		})
	}
}
