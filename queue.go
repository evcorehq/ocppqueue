package ocppqueue

import "context"

// Message is one message on the queue.
type Message struct {
	// Key puts messages in order: the messages of one key arrive one after
	// the other. The queue compares keys byte by byte and does not know what
	// they mean. It must not be empty.
	Key string

	// Body is what the message carries. The queue does not read it.
	Body []byte
}

// Queue is one connection to a queue server. A driver implements it, and it is
// safe for concurrent use.
type Queue interface {
	// Publish puts msg on destination. It returns when the server has stored
	// the message. After an error the message may or may not be on the queue.
	//
	// An empty destination or an empty key gives an error that wraps
	// [ErrInvalidMessage].
	Publish(ctx context.Context, destination string, msg Message) error

	// Receive waits for the next message of destination whose key is free,
	// and returns it. The caller ends every Delivery with Ack or Release: the
	// key gets no other message until then.
	//
	// It returns an error when ctx ends before a message arrives. An empty
	// destination gives an error that wraps [ErrInvalidMessage].
	Receive(ctx context.Context, destination string) (Delivery, error)

	// Close ends the connection. It gives back every message that this Queue
	// received and that is still in work, so another receiver gets it at once.
	// Later calls, and a Receive that waits, return an error that wraps
	// [ErrClosed]. A second Close does nothing.
	Close() error
}

// Delivery is one message in work. The receiver ends it once, with Ack or
// Release. It is safe for concurrent use.
type Delivery interface {
	// ID names the message. No two messages have the same ID, and it stays
	// the same when the message arrives again.
	ID() string

	// Message returns the message.
	Message() Message

	// Ack removes the message from the queue: the work is done. When Ack
	// fails, the message can arrive again. [ErrLost] says that the queue took
	// the message back before the Ack.
	//
	// Ack ends the Delivery, also when it fails. A later Ack or Release
	// returns an error that wraps [ErrSettled].
	Ack(ctx context.Context) error

	// Release gives the message back: it arrives again, before any later one
	// of its key. It does so even when ctx has ended.
	//
	// Release ends the Delivery, like Ack.
	Release(ctx context.Context) error
}
