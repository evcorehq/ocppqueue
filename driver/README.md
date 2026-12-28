# driver

[![Go Reference](https://pkg.go.dev/badge/github.com/evcorehq/ocppqueue/driver.svg)](https://pkg.go.dev/github.com/evcorehq/ocppqueue/driver)

Package `driver` opens the queue that a URL names. A program calls `Open` with
one setting, and its operator chooses the server.

| Scheme | Driver |
| --- | --- |
| `redis://` | [`redis`](../redis), for Redis and Valkey |
| `rediss://` | The same, with TLS |
| `unix://` | The same, on a Unix socket of this host |

```go
queue, err := driver.Open(ctx, os.Getenv("QUEUE_URL"))
```

Another scheme gives `ErrUnknownScheme`. No error of this package shows the URL,
because it can hold a password.

This package imports every driver. A program that always uses the same server can
import that driver alone.

To add a driver, write its package, then add its scheme to `Open`, to the table
above and to the tests.

[Back to ocppqueue](../README.md)
