# LogBroker

A Kafka-style log broker in Go. Producers append records to partitioned topics,
consumers stream them back from any offset, and everything is stored in
append-only segment files on disk. The API is gRPC, defined in `api/broker.proto`.

## Layout

```
api/        protobuf definition
pb/         generated gRPC code (make gen)
cmd/broker  broker binary
cmd/client  CLI client
internal/   server and storage
```

## Quick start

Requires Go 1.26.7+. No `protoc` install: `buf` and the Go plugins are pinned as
tool dependencies in `go.mod`.

```bash
make build
./bin/broker -dir /tmp/logbroker                  # terminal 1

./bin/client create -topic orders -partitions 2
./bin/client consume -topic orders -partition 0   # terminal 2, waits for data
./bin/client produce -topic orders -partition 0   # terminal 3, type lines
```

`make run` starts the broker with `DATA_DIR=/tmp/logbrokerbase` and `PORT=50051`,
both overridable: `make run DATA_DIR=./data PORT=6000`.

## Broker

| Flag    | Default | Meaning                                |
|---------|---------|----------------------------------------|
| `-dir`  | none    | data directory (required)              |
| `-port` | `50051` | listens on all interfaces at this port |

Segment size (4 MiB) and retention (256 segments per partition, about 1 GiB) are
hard-coded in `cmd/broker/main.go`. When a partition exceeds 256 segments its
oldest segment is deleted, and those offsets can no longer be read.

Stop it with Ctrl+C. Data written with `-acks leader` is fsynced before the
client gets its offset; data written with `-acks none` may be lost on a crash.

## Client

```
client [-server host:port] [-timeout 5s] <command> [flags]
```

| Command   | Flags                                          |
|-----------|------------------------------------------------|
| `create`  | `-topic`, `-partitions` (default 1)            |
| `list`    | none                                           |
| `produce` | `-topic`, `-partition`, `-acks leader\|none`   |
| `consume` | `-topic`, `-partition`, `-offset` (default 0)  |

`produce` reads stdin one line per record and prints each assigned offset.
Blank lines are skipped. Piping works (`seq 100 | ./bin/client produce -topic t`);
the client exits with status 1 at end of input. Records are sent without a key:
the API accepts keys, the CLI does not set them yet.

`consume` prints `[offset=N] value` and keeps waiting for new records until
Ctrl+C. New records show up within about 75 ms (the server polls).

Things that may surprise you:

- Producing to a partition that was never created creates it.
- So does consuming from one: a typo in `-topic` creates an empty topic and the
  consumer waits forever instead of failing.
- Consuming an offset that retention already deleted fails with an internal
  error rather than a clear "out of range".

## Development

| Target            | Does                                                  |
|-------------------|-------------------------------------------------------|
| `make gen`        | regenerate `pb/` after editing the proto              |
| `make test`       | unit tests and in-process gRPC tests                  |
| `make race`       | tests with the race detector                          |
| `make check`      | fail on stale `pb/`, then vet and race                |
| `make bench`      | benchmarks                                            |
| `make fmt`/`vet`  | gofmt / go vet                                        |
| `make lint`       | buf lint on the proto                                 |

`make help` lists all targets.

## Storage

Each partition is a directory named `<topic>-<partition>` under `-dir`, holding
segments named by their first offset:

```
orders-0/
  00000000000000000000.log     records
  00000000000000000000.index   sparse offset -> byte position, every 4 KiB
  00000000000000065536.log     next segment, starts at offset 65536
  00000000000000065536.index
```

A record on disk is a 24-byte header (offset, timestamp, key length, value
length, big-endian) followed by the key and value. Only the last segment is
written to; older ones are sealed. On startup the broker rebuilds the index of
the last segment by scanning it.
