# 0001. The Redis driver keeps one line for each key, in scripts

- Status: Accepted
- Date: 2026-12-28

## Context

The queue must keep the messages of a key in order, with one of them in work at a
time, and lose none when a receiver dies. The first driver is for Redis and
Valkey, which speak the same protocol.

Redis Streams order the messages of a stream, not of a key. A consumer group
hands the messages of one key to several receivers at once. So a driver on
streams needs a fixed number of streams, a lease for each one, and a receiver
that sorts the messages of its streams by key. When an instance starts or stops,
the streams change hands.

## Decision

The driver keeps its own state for each destination, in seven Redis keys, and
changes it only with Lua scripts. The server runs a script as one step.

| Redis key | Type | Holds |
| --- | --- | --- |
| `messages` | Sorted set | Every message, sorted by key and number |
| `ready` | List | The keys that have a message and none in work |
| `work` | Sorted set | The keys with a message in work, by end of lease |
| `holders` | Hash | The token of the receiver of each key in work |
| `counter` | Number | The number of the last message |
| `done` | Sorted set | The messages stored and the work ended in the last minute, so that a script which runs twice has one effect |
| `tokens` | Hash | The key in work of each token. It is the reverse of `holders`, so no script reads all holders |

- A key with messages is in `ready` or in `work`, never in both.
- **Receive** takes the first key of `ready` and gives its oldest message, with a
  lease of 15 seconds. The driver renews the lease every 5 seconds until the Ack.
- **Ack** removes the message, and **Release** keeps it. Both work only with the
  token of the current receiver. Then the key goes to the end of `ready` when it
  has more messages.
- A server that stops and goes on can give a message to a Receive that has given
  up. The driver remembers the token of each such call for one minute, and tries
  once each second to give back what it holds. That takes longer while the
  server does not answer.
- When a receiver dies, its lease ends. The next Receive puts the key at the
  front of `ready`.
- A script that makes a key ready also sends a signal over Pub/Sub. A signal can
  get lost, so the receivers also ask the server once each second.
- The server deletes the seven keys one hour after the last use. A destination in
  use keeps every message until its Ack.

The driver uses the client
[go-redis](https://github.com/redis/go-redis), because it reconnects, supports TLS
and runs scripts.

## Consequences

- A slow station never holds up another one, and an instance can start or stop
  without a handover.
- After a crash, the messages in work arrive again within 16 seconds. The gateway
  holds the messages of a station for 30 seconds, so the station stays connected.
- One destination lives on one server. A cluster cannot spread it.
- One message costs three scripts. On a container with `appendonly yes`, 16
  receivers moved about 13,000 messages of 200 bytes each second
  (`make test-bench` with `REDIS_URL`).
- The server must keep its data (`appendonly yes`) and must not delete keys when
  the memory is full (`maxmemory-policy noeviction`).
