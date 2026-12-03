# LogBroker

A Kafka-style log broker in Go. Producers append records to partitioned topics,
consumers stream them back from any offset, and everything is stored in
append-only segment files on disk. The API is gRPC, defined in `api/broker.proto`.

## Layout

```
api/        protobuf definition
pb/         generated gRPC code (make gen)
cmd/broker  broker binary
internal/   server and storage
```

## Running the broker

Requires Go 1.26.7+. No `protoc` install: `buf`, `grpcurl` and the Go plugins are
pinned as tool dependencies in `go.mod`.

```bash
make build
./bin/broker -dir /tmp/logbroker
```

| Flag             | Default  | Meaning                                |
|------------------|----------|----------------------------------------|
| `-dir`           | none     | data directory (required)              |
| `-port`          | `50051`  | listens on all interfaces at this port |
| `-segment-bytes` | 10 MiB   | max bytes per segment file             |
| `-max-segments`  | `256`    | segments kept per partition, minimum 1 |

When a partition exceeds `-max-segments`, its oldest segment is deleted and those
offsets can no longer be read. A single record larger than `-segment-bytes`
cannot be produced.

Ctrl+C or SIGTERM stops the broker gracefully: it stops accepting requests, gives
running ones 5 seconds, then flushes storage and exits.

## Talking to it with grpcurl

The broker exposes gRPC reflection, so grpcurl reads the API from the running
server. Define a helper once per shell:

```bash
lb() { go tool grpcurl -plaintext -d "$2" localhost:50051 "logbroker.v1.BrokerService/$1"; }
```

Discover the API:

```bash
go tool grpcurl -plaintext localhost:50051 list
go tool grpcurl -plaintext localhost:50051 describe logbroker.v1.BrokerService
go tool grpcurl -plaintext localhost:50051 describe logbroker.v1.ProduceRequest
go tool grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Create and list topics:

```bash
lb CreateTopic '{"name": "orders", "num_partitions": 2}'
lb ListTopics '{}'
```

Returns the earliest retained offset and the next offset to be written:

```bash
lb GetOffsets '{"topic": "orders"}'
```

Produce. `key` and `value` are `bytes`, which the JSON mapping encodes as base64:

```bash
lb Produce "{\"topic\": \"orders\", \"partition\": 0, \"acks\": \"ACKS_LEADER\",
  \"records\": [{\"key\": \"$(printf user-1 | base64)\",
                 \"value\": \"$(printf hello | base64)\"}]}"
```

With `ACKS_LEADER` the record is fsynced before the response. With `ACKS_NONE`
(the default) it may be lost on a crash.

Consume streams records from `offset` (default 0) and stops at the end of the log.
`limit` caps how many are sent. With `"follow": true` it keeps waiting for new
records until Ctrl+C; they arrive within about 100 ms (the server polls).

```bash
lb Consume '{"topic": "orders"}'
lb Consume '{"topic": "orders", "offset": 1, "limit": 1}'
lb Consume '{"topic": "orders", "follow": true}' \
  | jq -r '"\(.offset // "0") \(.value | @base64d)"'
```

Things to know about the JSON and the server:

- Fields equal to their zero value are omitted from output, so offset 0 has no
  `offset` key. 64-bit integers are printed as strings. Timestamps print as RFC 3339

- Consuming an offset that retention already deleted fails with OutOfRange,
  and the message names the earliest offset still kept.

- Producing to a partition that doesn't exist creates it.
  Consuming from one fails with NotFound.

## Development

| Target            | Does                                     |
|-------------------|------------------------------------------|
| `make gen`        | regenerate `pb/` after editing the proto |
| `make test`       | unit tests and in-process gRPC tests     |
| `make race`       | tests with the race detector             |
| `make check`      | fail on stale `pb/`, then vet and race   |
| `make bench`      | benchmarks                               |
| `make lint-proto` | buf lint on the proto                    |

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

A record on disk is a 28-byte header (offset, timestamp, key length, value
length, CRC) followed by the key and value. Only the last segment is
written to; older ones are sealed. On startup the broker rebuilds the index of
the last segment by scanning it.

On startup a torn or corrupt tail of the last segment is truncated.
