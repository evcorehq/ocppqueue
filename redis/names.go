package redis

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/evcorehq/ocppqueue"
)

// separator stands between the parts of a stored message: its key in
// hexadecimal, its number, its ID and its body. Only the body can hold it.
const separator = ":"

// errStored reports a stored message that this driver did not write.
var errStored = errors.New("cannot read the stored message")

// keysOf returns the names of the Redis keys of a destination, in the order in
// which the scripts expect them:
//
//   - messages, a sorted set: every message, sorted by key and number
//   - ready, a list: the keys that have a message and none in work
//   - work, a sorted set: the keys with a message in work, by end of lease
//   - holders, a hash: the token of the receiver of each key in work
//   - counter: the number of the last message
//   - done, a sorted set: the messages stored and the work ended in the last
//     minute, so that a script which runs twice has one effect
//   - tokens, a hash: the key in work of each token, the reverse of holders, so
//     that no script reads all holders
//
// The braces keep them together on one node of a cluster.
func keysOf(destination string) []string {
	prefix := channelOf(destination)

	return []string{
		prefix + ":messages",
		prefix + ":ready",
		prefix + ":work",
		prefix + ":holders",
		prefix + ":counter",
		prefix + ":done",
		prefix + ":tokens",
	}
}

// channelOf returns the channel that says that a key of the destination became
// ready.
func channelOf(destination string) string {
	return "ocppqueue:{" + destination + "}"
}

// stored is a message as the server returned it.
type stored struct {
	msg    ocppqueue.Message
	number string
	id     string
}

// encodeKey writes key in hexadecimal, so it cannot hold the separator.
func encodeKey(key string) string {
	return hex.EncodeToString([]byte(key))
}

// parse reads a stored message.
func parse(member string) (stored, error) {
	encoded, rest, _ := strings.Cut(member, separator)
	number, rest, _ := strings.Cut(rest, separator)

	name, body, whole := strings.Cut(rest, separator)
	if !whole {
		return stored{}, fmt.Errorf("%w: missing parts", errStored)
	}

	key, err := hex.DecodeString(encoded)
	if err != nil {
		return stored{}, fmt.Errorf("%w: %w", errStored, err)
	}

	return stored{
		msg: ocppqueue.Message{
			Key:  string(key),
			Body: []byte(body),
		},
		number: number,
		id:     name,
	}, nil
}
