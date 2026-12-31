# redis

[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppqueue/redis.svg)](https://pkg.go.dev/github.com/evcorehq/ocppqueue/redis)

Package `redis` is the queue on Redis or Valkey, which speak the same protocol. CI
tests it on Redis 8 and Valkey 9.

```go
queue, err := redis.Open(ctx, "rediss://user:password@redis.example.com:6379/0")
```

## Set up the server

```text
appendonly yes
maxmemory-policy noeviction
```

Without the first, a restart of the server loses the messages that wait. With
another policy than the second, a full server deletes messages. The driver does not
check the two settings.

## How it works

Each destination has seven keys on the server:

| Key | Type | Holds |
| --- | --- | --- |
| `ocppqueue:{destination}:messages` | Sorted set | Every message, by key and number |
| `ocppqueue:{destination}:ready` | List | The keys that have a message and none in work |
| `ocppqueue:{destination}:work` | Sorted set | The keys in work, by the end of their lease |
| `ocppqueue:{destination}:holders` | Hash | Who holds each key in work |
| `ocppqueue:{destination}:counter` | Number | The number of the last message |
| `ocppqueue:{destination}:done` | Sorted set | The messages stored and the work ended in the last minute. The client sends a script again when it lost the reply; the second run then changes nothing |
| `ocppqueue:{destination}:tokens` | Hash | The key in work of each holder, so that no script reads all holders |

A receiver holds a key with a lease of 15 seconds and renews it every 5 seconds.
When the receiver dies, the lease ends, and another one gets the same message.
When a receiver lives but lost the reply, it tries once each second to give the
message back, until the server answers.
[ADR 0001](../docs/adr/0001-redis-with-scripts.md) explains why the driver uses
no Redis stream.

To look at a queue that does not move:

```sh
redis-cli ZCARD 'ocppqueue:{core}:messages'          # messages that wait or are in work
redis-cli LLEN 'ocppqueue:{core}:ready'              # keys that no receiver has taken
redis-cli ZRANGE 'ocppqueue:{core}:work' 0 -1 WITHSCORES
```

The keys are in hexadecimal.

## Files

| File | What it holds |
| --- | --- |
| `redis.go` | `Open`, `Publish`, `Receive`, `Close`, and the renewal of the leases |
| `delivery.go` | `Ack` and `Release` |
| `lost.go` | Gives back what the calls that lost their reply still hold |
| `names.go` | The names of the keys on the server and the form of a stored message |
| `scripts.go` | Loads the scripts |
| `publish.lua`, `receive.lua`, `renew.lua`, `finish.lua`, `giveback.lua` | One script for each step. The server runs a script whole, so no failure leaves a step half done |

## Tests

```sh
make test-integration                                  # needs Docker
REDIS_URL=redis://localhost:6379/0 make test-bench     # messages each second
```

[Back to ocppqueue](../README.md)
