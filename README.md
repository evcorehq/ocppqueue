# ocppqueue

[![CI](https://github.com/evcorehq/ocppqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/evcorehq/ocppqueue/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppqueue.svg)](https://pkg.go.dev/github.com/evcorehq/ocppqueue)
[![Go version](https://img.shields.io/github/go-mod/go-version/evcorehq/ocppqueue?logo=go)](#requirements)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`ocppqueue` is the queue between the OCPP gateway and the OCPP core, with a
driver for each queue server. Use the server that your team already runs.

> **Status:** in development, before v1.0.0. The API can change in any
> version, so pin the one that you use.
> [CHANGELOG.md](CHANGELOG.md) lists each change.

## Overview

The gateway holds the WebSocket of each station. The core applies the OCPP
rules. They run apart and talk only through this queue. The queue carries bytes:
it knows no OCPP message.

| Operation | Meaning |
| --- | --- |
| `Publish` | Put a message on a destination |
| `Receive` | Take the next message of a destination |
| `Ack` | The work is done: remove the message |
| `Release` | Give the message back: it arrives again before any later one of its key |

Every driver keeps the same rules:

- **Order for each key.** The messages of one key arrive in the order in which
  they were published.
- **One at a time for each key.** A message does not arrive while an earlier one
  of its key is still in work.
- **At least once.** When a receiver dies before the Ack, another one gets the
  message, with the same ID.

## Drivers

| Package | Server |
| --- | --- |
| [redis](https://pkg.go.dev/github.com/evcorehq/ocppqueue/redis) | Redis and Valkey. Tested on Redis 8 and Valkey 9 |
| [memory](https://pkg.go.dev/github.com/evcorehq/ocppqueue/memory) | None: the messages stay in the process. For tests, and for programs that run both sides in one process |

[`driver.Open`](https://pkg.go.dev/github.com/evcorehq/ocppqueue/driver) selects
the driver by the scheme of a URL, so an operator chooses the server with one
setting: `redis://`, `rediss://` (TLS) or `unix://` (a Unix socket).

The Redis or Valkey server needs `appendonly yes`, or a restart loses the messages
that wait. Keep its default `maxmemory-policy noeviction`.
[ADR 0001](docs/adr/0001-redis-with-scripts.md) says how the driver works.

To write a driver for another server, implement `ocppqueue.Queue` and call
[`queuetest.Run`](https://pkg.go.dev/github.com/evcorehq/ocppqueue/queuetest) in
its tests. It checks the rules above.

## Requirements

- Go 1.26 or later.

## Install

```sh
go get github.com/evcorehq/ocppqueue
```

## Usage

```go
// One queue in the gateway and one in the core.
queue, err := driver.Open(ctx, "redis://localhost:6379/0")

err = queue.Publish(ctx, "core", ocppqueue.Message{
    Key:  "default/cs001", // the station: its messages stay in order
    Body: frame,
})

delivery, err := queue.Receive(ctx, "core")
// Do the work with delivery.Message().Body, then end the delivery.
err = delivery.Ack(ctx)
```

## Dependencies

The standard library comes first. This module uses only these outside
modules:

| Module | Why |
| --- | --- |
| [go-redis](https://github.com/redis/go-redis) | The client of Redis and Valkey: it reconnects, supports TLS and runs scripts. Only package `redis` uses it |
| [testcontainers-go](https://github.com/testcontainers/testcontainers-go) | Starts the queue servers of the integration tests. Only tests use it |

## Documentation

- [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocppqueue): the API
  reference and the runnable examples.
- [docs/](docs/README.md): design notes and architecture decision records.
- [docs/testing.md](docs/testing.md): the testing policy: the test
  levels, what a change owes, and how to run each level.
- [AGENTS.md](AGENTS.md): the commands and rules for people and coding
  agents who change this repository.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). By opening a pull request you accept
the [Contributor License Agreement](CLA.md).

## License

[MIT](LICENSE), copyright Alexis Sánchez.
