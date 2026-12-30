package redis

import (
	"context"
	"time"
)

// lostWork is a token of this queue that may still hold a message on the
// server, although no receiver works on it. The server runs a command that
// waited in its buffer, also when the client has given up.
type lostWork struct {
	since       time.Time
	destination string
}

// lose remembers the token of a call that failed, so that giveBackLost gives
// back what it holds.
func (q *Queue) lose(destination, token string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.lost[token] = lostWork{since: time.Now(), destination: destination}
}

// giveBackLost gives back the messages of the lost tokens. The server can run
// the command of a lost token later, so each token stays for doneTime.
func (q *Queue) giveBackLost(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, closeTime)
	defer cancel()

	for destination, tokens := range q.lostTokens() {
		args := append([]any{
			channelOf(destination), q.timing.keep.Milliseconds(),
		}, tokens...)

		_ = q.scripts.giveBack.Run(
			ctx, q.client, keysOf(destination), args...,
		).Err()
	}
}

// lostTokens forgets the old tokens and returns the others, for each
// destination.
func (q *Queue) lostTokens() map[string][]any {
	q.mu.Lock()
	defer q.mu.Unlock()

	tokens := map[string][]any{}

	for token, work := range q.lost {
		if time.Since(work.since) > doneTime {
			delete(q.lost, token)

			continue
		}

		tokens[work.destination] = append(tokens[work.destination], token)
	}

	return tokens
}

// recoverLost gives back the messages of the lost tokens at each poll until
// Close.
func (q *Queue) recoverLost() {
	ticker := time.NewTicker(q.timing.poll)
	defer ticker.Stop()

	for {
		select {
		case <-q.done:
			return
		case <-ticker.C:
			q.giveBackLost(context.Background())
		}
	}
}
