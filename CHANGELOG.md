# Changelog

All notable changes to this project are listed in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
with the section names of Conventional Changelog. The project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Bug Fixes

- Redis driver: the error of `redis.Open` no longer shows a part of the password
  of a Unix socket when the password had a `/` that was not escaped. `redis.Open`
  refuses an address with a `#`, or with an `@` in the path: write `%23` and
  `%40`. ([#25](https://github.com/evcorehq/ocppqueue/issues/25))
- Redis driver: the error of an address that `redis.Open` cannot read no longer
  shows a part of the password. It did when the password had a `/` or a `?` that
  was not escaped. The error now names the form of the address, and how to escape
  those characters. ([#23](https://github.com/evcorehq/ocppqueue/pull/23))

### Documentation

- The testing guide names PostgreSQL 16, the oldest version that EVCore supports,
  in place of 19.

## [v0.1.3] - 2027-01-01

### Bug Fixes

- Redis driver: the time of a `Receive` no longer grows with the number of
  messages in work. With 10,000 of them, one message took about 15 times as long
  as with none. A destination has one more key on the server, `tokens`.

## [v0.1.2] - 2026-12-31

### Bug Fixes

- Redis driver: when the server stops and goes on, a message that it gave to a
  Receive that had given up arrives again soon after the server answers: the
  driver tries to give it back once each second. Before, it waited for the end
  of the lease, 15 seconds.
- Redis driver: `Close` ends after 2 seconds when the server does not answer. It
  could take 10 seconds. It gives back the messages in work side by side, so
  many of them fit in that time.
- Redis driver: `redis.Open` turns off the log of the client go-redis, which
  wrote plain text to standard error.
- Redis driver: when the client lost the reply of a script inside one Receive
  and sent the script again, it could get another message, and the first one
  waited for the end of the lease, 15 seconds. The script now returns the same
  message. A new call of Receive still takes the next message that is ready.

### Build System

- Each pull request runs the strictness suite of `ocpp-conformance`: rules of the
  OCPP spec against the real engine, built with the change. `AGENTS.md` says what
  to do when a rule fails.
- CI keeps the Go modules and the compiled code between runs, and skips its jobs
  on `main` when a pull request passed with the same files.
- `govulncheck` runs in the Test job of a pull request. The Security workflow
  runs every Sunday only.

## [v0.1.1] - 2026-12-30

### Bug Fixes

- redis: `Release` and `Ack` set the end time of the destination. Before, a key
  could stay on the server for ever, and later two receivers could hold one
  message.
- redis: the queue renews its leases also when the memory of the server is full.
  Before, a second receiver got a message that was still in work.
- redis: a script that the client sends again after a lost reply has one effect.
  Before, one `Publish` could store two messages, and an `Ack` that removed its
  message could return `ErrLost`.
- redis: `Publish` and `Receive` return at the deadline of their context when
  the server hangs, and `Close` gives the messages back within 5 seconds in
  total.

### Documentation

- `CONTRIBUTING.md` says when the module path needs the major version, such as
  `/v2`.

### Build System

- `scripts/release.sh` stops when the Full tests workflow did not pass for the
  files that it releases.
- CI and the Weekly workflow run the tests on the latest stable Go only. The
  other CI jobs still compile the module with the minimum version in `go.mod`.
- CI runs the short checks in one job. The Weekly workflow runs on Sundays and on
  `release/` branches, not on each merge to `main`. The Dependency Review
  workflow is removed; `govulncheck` still checks each pull request.
- The integration tests skip on Windows, where the runners of GitHub have no
  Linux containers. `TESTDB_REQUIRE_DOCKER=1` runs them.
- The workflow Weekly is now Full tests, and Weekly Security is now Security.
- `make test-coverage` and `make test-bench` fail on macOS too when a test
  fails.
- `make test-fuzz` fails when a package does not compile. Before, it left out the
  fuzz targets of that package and passed.
- CI also shows the compile errors of `go vet` at their line in the pull request.
- CI shows the last diagnostic of a tool also when its output has no line break
  at the end.
- `scripts/release.sh` also stops for an untracked file, and removes the local
  tag when a hook or a rule declines it at every push address of origin, so the
  release can run again.
- `make api-diff`, the check for a breaking change in CI and the annotations of
  CI handle a base without a `go.mod`, a long list of commits and a file name
  with a comma.

## [v0.1.0] - 2026-12-28

The first release. The API can change in any version before v1.0.0.

### Features

- Add the port of the queue between the OCPP gateway and the OCPP core:
  `Queue`, `Message` and `Delivery`. It has four operations, Publish, Receive,
  Ack and Release, so that many queue servers can implement it.
- Add package `memory`, the driver that keeps the messages in the process.
- Add package `redis`, the driver for Redis and Valkey.
- Add package `driver`, which selects the driver by the scheme of a URL:
  `redis://`, `rediss://` or `unix://`.
- Add package `queuetest`, the checks that every driver passes.
