# LogBroker

A Kafka-style log broker in Go. Producers append records to partitioned topics,
consumers stream them back from any offset, and everything is stored in
append-only segment files on disk. The API is gRPC, defined in
`api/logbroker/v1/broker.proto`.

## Layout

```
api/        protobuf definition
pb/         generated gRPC code (make gen)
client/     Go client package
cmd/broker  broker binary
cmd/lb      command-line client
internal/   server and storage
```

## Running the broker

Requires Go 1.26.7+. No `protoc` install: `buf`, `grpcurl` and the Go plugins are
pinned as tool dependencies in `go.mod`.

```bash
make build
./bin/broker -dir /tmp/logbroker
```

`make build` puts both `bin/broker` and `bin/lb` in place.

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

## Using lb

`lb` talks to `localhost:50051`; set `LB_ADDR` or pass `-addr` for another broker.
`lb -h` lists the commands and `lb <command> -h` their flags. Flags can go before
or after the topic.

Topics:

```bash
./bin/lb topic create orders -p 2
./bin/lb topic list
```

Produce reads stdin and sends one record per line, then prints each offset:

```bash
echo hello | ./bin/lb produce orders
printf 'shipped\ndelivered\n' | ./bin/lb produce orders -k order-42 -acks leader
seq 1 100 | ./bin/lb produce orders -p 1
```

With `-acks leader` each record is fsynced before the reply. The default, `none`,
replies first, so a crash can lose the last records.

Consume prints records and exits at the end of the log:

```bash
./bin/lb consume orders
./bin/lb consume orders -format '%o %k %v'
./bin/lb consume orders -p 1 -o -5
./bin/lb consume orders -p 1 -o 10 -n 3 -format '%p/%o %t %v'
```

| Flag      | Meaning                                                              |
|-----------|----------------------------------------------------------------------|
| `-o`      | `start` (default), `end`, an offset, or `-n` for the last n records  |
| `-n`      | stop after n records                                                 |
| `-f`      | keep waiting for new records until Ctrl+C                            |
| `-format` | `%o` offset, `%k` key, `%v` value, `%t` time, `%p` partition         |

Follow a partition in one terminal and produce from another; records show up as
soon as they are written:

```bash
./bin/lb consume orders -o end -f -format '%o %v'
```

```bash
./bin/lb produce orders
```

Offsets: `earliest` is the first record still on disk, `latest` is the offset the
next record will get.

```bash
./bin/lb offsets orders
```

Errors print the gRPC code and exit 1, for example
`lb: NotFound: partition not found: nope-0`.

## Using the client from Go

```go
c, err := client.New("localhost:50051")
if err != nil {
	return err
}
defer c.Close()

_, err = c.Produce(ctx, "orders", 0, client.AcksLeader,
	client.Record{Key: []byte("order-42"), Value: []byte("shipped")})

for rec, err := range c.Consume(ctx, "orders", 0, client.ConsumeOptions{Follow: true}) {
	if err != nil {
		return err
	}
	fmt.Println(rec.Offset, string(rec.Value))
}
```

Breaking out of the loop closes the stream. Errors are gRPC status errors, so
`status.Code(err)` tells them apart.

## Things to know

- Topic names are 1 to 200 characters of `a-z A-Z 0-9 . _ -`.
- Producing to a partition that doesn't exist creates it. Consuming from one, or
  asking for its offsets, fails with `NotFound`.
- Consuming an offset that retention already deleted fails with `OutOfRange`, and
  the message names the earliest offset still kept.

## Debugging with grpcurl

The broker exposes gRPC reflection, so grpcurl can call it without the proto
file. `bytes` fields are base64 in its JSON.

```bash
go tool grpcurl -plaintext localhost:50051 describe logbroker.v1.BrokerService
go tool grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
go tool grpcurl -plaintext -d '{"topic": "orders"}' \
  localhost:50051 logbroker.v1.BrokerService/GetOffsets
```

## Development

| Target            | Does                                     |
|-------------------|------------------------------------------|
| `make build`      | build `bin/broker` and `bin/lb`          |
| `make gen`        | regenerate `pb/` after editing the proto |
| `make test`       | unit tests and in-process gRPC tests     |
| `make race`       | tests with the race detector             |
| `make check`      | vet, then tests with the race detector   |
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
length, CRC32, big-endian) followed by the key and value. Only the last segment
is written to; older ones are sealed. On startup the broker scans the last
segment, rebuilds its index, and truncates any torn or corrupt tail.
