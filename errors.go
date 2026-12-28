package ocppqueue

import "errors"

// ErrInvalidMessage reports an empty destination or an empty key.
var ErrInvalidMessage = errors.New("invalid queue message")

// ErrSettled reports an Ack or a Release on a [Delivery] that has already
// ended.
var ErrSettled = errors.New("delivery already ended")

// ErrLost reports that the queue took the message back before the receiver
// ended the [Delivery]. The message arrives again, or it already has.
var ErrLost = errors.New("message was given back to the queue")

// ErrClosed reports a call on a [Queue] after its Close.
var ErrClosed = errors.New("queue is closed")
