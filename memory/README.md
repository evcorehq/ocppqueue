# memory

[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppqueue/memory.svg)](https://pkg.go.dev/github.com/evcorehq/ocppqueue/memory)

Package `memory` is the queue without a server: the messages stay in the process.
It keeps every rule of [`ocppqueue`](../README.md), so code that works on it also
works on Redis or Valkey.

Use it:

- in tests, which then need no server;
- in a program that runs the gateway and the core in one process.

Do not use it between two processes, or when a restart must not lose the messages
that wait.

```go
broker := memory.NewBroker() // in place of the server
gateway := broker.Open()     // one connection for each side
core := broker.Open()
```

Two queues share their messages only when they come from the same `Broker`. A
receiver never dies here: to test that case, call `Close` on its queue, which
gives back its messages.

[Back to ocppqueue](../README.md)
