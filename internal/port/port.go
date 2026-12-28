// Package port holds the parts of the queue port that every driver of this
// module shares.
package port

import (
	"fmt"

	"github.com/evcorehq/ocppqueue"
)

// CheckDestination returns an error that wraps
// [ocppqueue.ErrInvalidMessage] when destination is empty.
func CheckDestination(destination string) error {
	if destination == "" {
		return fmt.Errorf("%w: empty destination", ocppqueue.ErrInvalidMessage)
	}

	return nil
}

// CheckMessage returns an error that wraps [ocppqueue.ErrInvalidMessage] when
// destination or the key of msg is empty.
func CheckMessage(destination string, msg ocppqueue.Message) error {
	err := CheckDestination(destination)
	if err != nil {
		return err
	}

	if msg.Key == "" {
		return fmt.Errorf("%w: empty key", ocppqueue.ErrInvalidMessage)
	}

	return nil
}
