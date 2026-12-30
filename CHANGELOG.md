# Changelog

All notable changes to this project are listed in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
with the section names of Conventional Changelog. The project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
