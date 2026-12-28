# queuetest

[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppqueue/queuetest.svg)](https://pkg.go.dev/github.com/evcorehq/ocppqueue/queuetest)

Package `queuetest` is the contract of a queue driver, as tests. A driver that
passes them works with the gateway and the core.

## Use it

```go
func TestQueue(t *testing.T) {
    address := startServer(t)

    queuetest.Run(t, func(t *testing.T) ocppqueue.Queue {
        queue, err := mydriver.Open(t.Context(), address)
        if err != nil {
            t.Fatal(err)
        }

        return queue
    })
}
```

`Run` calls `open` many times. Each call returns one more connection to the same
server, because several checks need two sides. `Run` closes them.

## What it checks

| Rule | Checks |
| --- | --- |
| A message arrives as it was sent | `Delivers`, `Destinations`, `AnyBytes` |
| Order for each key | `OrderPerKey`, `OrderAcrossQueues` |
| One at a time for each key | `OneAtATime`, `NoStarvation` |
| At least once | `ReleaseRedelivers`, `FailedAckRedelivers`, `CloseGivesBack` |
| The calls end as they should | `ReceiveWaits`, `EndsOnce`, `InvalidMessage`, `ContextEnds`, `Closed` |

It does not check a receiver that dies without a `Close`, because each server
learns it in its own way. A driver tests that itself: see
[`redis_integration_test.go`](../redis/redis_integration_test.go).

[Back to ocppqueue](../README.md)
