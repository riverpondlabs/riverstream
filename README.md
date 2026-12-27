# riverstream

[English](README.md) · [简体中文](README_ZH.md)

Riverstream is a SQLite-backed, Kafka-compatible message broker built for
tests and local data-lake sidecars: one static binary, embedded SQLite storage,
and the Kafka clients an application already uses.

```sh
go run ./cmd/riverstream serve                 # 127.0.0.1:9092, keeps riverstream.db
go run ./cmd/riverstream topic create orders   # over the Kafka protocol
printf 'a=1\nb=2\n' | go run ./cmd/riverstream cat produce orders --key-separator =
go run ./cmd/riverstream cat consume orders
```

Any Kafka client works against it at `127.0.0.1:9092`:

```sh
kcat -b 127.0.0.1:9092 -C -t orders -o earliest
```

## Why it is shaped this way

- **One binary, embedded SQLite.** No JVM, no cluster, no ZooKeeper.
  `sqlite:PATH` keeps the catalog in `PATH` and each topic's log in
  `PATH.streams/<uuid>.db` (so deleting a topic unlinks its file and returns
  disk space immediately; back up by stopping the broker and copying both);
  `memory://` is a broker that keeps nothing. URL options include
  `busy_timeout`, `synchronous`, `max_open_conns`, `max_open_streams` (default
  `128`) and `stream_idle_timeout` (default `5m`).
- **Wire-compatible, not a mock.** The Kafka protocol is answered at the
  versions a Kafka 3.9 broker answers, and older ones besides — down to the
  message sets of Kafka 0.8 to 0.10.2 — with real consumer-group rebalancing,
  idempotent producers and SASL over TLS. See
  [docs/compatibility.md](docs/compatibility.md).
- **A library first.** The broker embeds in a test binary and starts on an
  in-memory backend in a few lines.
- **Small enough to read.** Four layers behind ports — domain, storage,
  engine, protocol — with dependencies pointing inward and the composition
  root as the only place that knows every adapter. The reasoning is in
  [ARCHITECTURE.md](ARCHITECTURE.md).

## Running it

```
riverstream serve [-config FILE] [-storage URL] [-addr HOST:PORT]
                   [-admin-addr HOST:PORT] [-admin-token TOKEN]
                   [-cluster-id ID] [-log-level LEVEL]
```

Every flag is also an environment variable (`-addr` is `RIVERSTREAM_ADDR`,
and so on), and every setting can come from a YAML file. The defaults, the
file, the environment and the command line are applied in that order, each
overriding the last. `riverstream.yaml` in the working directory is read when
no file is named.

Or run it with [Redpanda Console](https://github.com/redpanda-data/console)
for a UI: `docker compose up` in this repository builds the broker and
serves both at `127.0.0.1:9092` and `http://127.0.0.1:8080`
([docker-compose.yml](docker-compose.yml)).

```yaml
storage:
  url: sqlite:/var/lib/riverstream/db
cluster_id: my-cluster
node_id: 1
engine:
  coordinator:
    empty_group_ttl: 168h     # forget an abandoned group after a week
    max_rebalance_timeout: 5m # a client cannot make a rebalance wait longer
listeners:
  - name: clients
    addr: 0.0.0.0:9092
    advertised: broker:9092      # what clients are told of, behind a proxy
    max_connections: 1000      # the default; 0 is no limit
    tls:
      cert: /etc/riverstream/tls.crt
      key: /etc/riverstream/tls.key
    auth:
      mechanisms: [SCRAM-SHA-256, SCRAM-SHA-512]
    admin_principals: [alice]    # who may manage SCRAM users over the wire
  - name: local                 # plain, and open to anyone on the host
    addr: 127.0.0.1:9093
kafka:
  # Every client from 0.8 onward is answered. Raise the floors to refuse the
  # versions before record batches, as Kafka 3.9 does (3 and 4):
  # min_produce_version: 3
  # min_fetch_version: 4
  default_partitions: 3
  auto_create_topics: true
  auto_create_on_produce: false # a produce to a missing topic makes it too; not Kafka's way
  max_message_bytes: 1048576     # the largest batch of records a topic takes, as Kafka's message.max.bytes; 0 takes the default
  retention: 168h                # how long records are kept, as Kafka's log.retention.ms; -1s keeps them for good, 0s takes the default (a week)
  timestamp_type: CreateTime       # who stamps a topic's records where it sets none, as Kafka's log.message.timestamp.type; LogAppendTime has the broker stamp them
  max_timestamp_skew: -1s          # how far ahead of the broker's clock a record may be stamped where a topic sets no limit, as Kafka's log.message.timestamp.after.max.ms
  max_timestamp_lag: -1s           # how far behind it may be, as Kafka's log.message.timestamp.before.max.ms; for both, 0s or a negative one is no limit
admin:
  addr: 127.0.0.1:9100
  token: change-me             # optional; required on every request when set
log:
  level: info
```

Storage is `sqlite:PATH` (WAL mode, one writer, safe for one broker process),
`pebble:DIR` for a log that outgrows one file, or `memory://` for a broker
that keeps nothing. The storage keeps the cluster's id from its first start; a
config naming another id is refused.

In a file the storage is named in either of two ways: as a URL, whose query
carries the backend's options, or by the backend's name with its options
under the key of that name, which reads better than a query string:

```yaml
storage:
  backend: pebble
  pebble:
    dir: /var/lib/riverstream/stream
    sync: true               # flush every commit to the disk
    cache: 64MiB             # the block cache; 8MiB by default
    memtable: 16MiB          # a memory table; 4MiB by default
```

```yaml
storage:
  backend: sqlite
  sqlite:
    path: /var/lib/riverstream/db
    busy_timeout: 5s         # how long a write waits for another process's lock
    synchronous: normal      # off, normal or full
    max_open_conns: 8        # how many connections serve one database's reads
    max_open_streams: 128    # how many streams' log files are open at once
    stream_idle_timeout: 5m  # how long a stream's file stays open unused; 0s keeps all
```

A file names the storage one way or the other, not both. `-storage` and
`RIVERSTREAM_STORAGE` always take a URL, and the URL they give is the whole of
the storage, over whatever the file said.

`pebble:DIR` keeps a log-structured store in a directory. A read costs the
same at any depth of the log, the room a deleted log took is reclaimed as the
store compacts, and it takes more small writes a second than SQLite does. The
directory is held by the one process that opened it, so the `user` commands
are run while the broker is stopped.

### Security

- **TLS**: give a listener `tls.cert` and `tls.key` (PEM). The handshake is
  made before the protocol reads a byte; TLS 1.2 is the oldest served.
- **SASL**: PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512, by a listener's
  `auth.mechanisms`. Credentials are kept in the broker's storage as a salt
  and a PBKDF2-derived key at 4096 iterations or more; PLAIN checks a salted
  key too, so no password is ever stored. Use PLAIN over TLS alone.

  ```sh
  riverstream user add alice                      # every mechanism; asks for the password
  riverstream user add bob -mechanism PLAIN -storage sqlite:/var/lib/riverstream/db
  riverstream user list
  riverstream user delete alice -mechanism SCRAM-SHA-512
  ```

  A `user` command goes to the storage the broker's configuration names: the
  file `-config` or `RIVERSTREAM_CONFIG` names, `riverstream.yaml` in the
  working directory, and over either, the URL that `-storage` or
  `RIVERSTREAM_STORAGE` gives.

  A user made while the broker serves is let in from then on. Kafka admin
  clients manage SCRAM credentials over the wire as well, through the
  `AlterUserScramCredentials` and `DescribeUserScramCredentials` APIs. On a
  listener that authenticates, those APIs are open only to the principals
  named in its `admin_principals`: authentication is not authorization, and a
  normal client must not be able to make or delete users. A listener with no
  authentication has no such boundary to enforce.
- **Operations endpoint**: `admin.token` is required on every `/healthz`,
  `/stats`, `/metrics` and `/vacuum` request when set, as a bearer token or
  `X-Admin-Token`. An endpoint on a non-loopback address without a token is
  logged as a warning at start.

**There is no general authorization.** A listener that lets a client in also
lets it produce and consume; SCRAM credential management is limited to its
`admin_principals`. Bind authenticated listeners to the networks that should
reach them.

### Operations endpoint

With `admin.addr` set, the broker serves:

| Path       | What it says                                                |
|------------|-------------------------------------------------------------|
| `/livez`   | `ok` while the process is up                                |
| `/readyz`  | `ok` while the storage answers, 503 otherwise               |
| `/healthz` | the older name for `/readyz`                                |
| `/stats`   | JSON: version, cluster, listeners, streams, groups, counts   |
| `/metrics` | Prometheus: connections, requests and bytes by API           |
| `/vacuum`  | POST: rewrite the storage now, answered with the bytes given back |

`POST /vacuum` runs however busy the broker is, rewriting every file with
reclaimable room; appends to a stream wait only while its own file is being
rewritten. The vacuum the broker runs on its own waits for an idle moment
instead — a minute without a produce — and rewrites each file that has more
than 64 MiB of reclaimable room, both set by `engine.vacuum_idle` and
`engine.vacuum_min_reclaim` (a `vacuum_idle` of `-1s` turns the automatic
vacuum off). Truncated records leave a stream's file as large as it grew to
hold them until a vacuum runs; deleting a topic removes its file immediately.

### Docker

Images for `linux/amd64` and `linux/arm64` are published to
[GHCR](https://github.com/riverpondlabs/riverstream/pkgs/container/riverstream)
for every `v*` tag:

```sh
docker run -p 9092:9092 -p 9100:9100 -v riverstream:/data \
  ghcr.io/riverpondlabs/riverstream:latest
```

Or build the image yourself:

```sh
docker build -t riverstream .
docker run -p 9092:9092 -p 9100:9100 -v riverstream:/data riverstream
```

## Embedding it

The broker is a library first. A test starts one in process, on the memory
backend, and hands clients an address:

```go
cfg := riverstream.DefaultConfig()
cfg.Storage.URL = "memory://"
cfg.Listeners = []riverstream.Listener{{Protocol: "kafka", Addr: "127.0.0.1:0"}}
b, err := riverstream.New(cfg) // binds the listeners
if err != nil {
	return err
}
defer b.Close()
go b.Run(ctx)
addr := b.KafkaAddr() // hand this to a Kafka client
```

`Broker.Engine()` gives the engine to a caller that would rather do in
process what a client does over the wire; `Broker.Store()` gives the storage
backend. A caller that needs only what the backend has — the users it holds,
where it keeps its data — asks the engine for it (`Engine.Principals()`,
`Engine.StorageLocation()`) rather than reaching into the backend directly.

## What it speaks

The Kafka protocol as Kafka 3.9 brokers answer it, for everyday use: produce
and fetch, consumer groups with rebalancing, offsets, topics and their
configs, metadata, and SASL. What is left out on purpose is transactions,
the next generation of consumer groups (KIP-848), ACLs, quotas and fetch
sessions; [docs/compatibility.md](docs/compatibility.md) has the versions,
the differences, and which clients were tested.

## Development

```
make test      # go test ./...
make race      # under the race detector
make lint      # golangci-lint
make build     # bin/
```

The layout and the reasoning behind it are in
[ARCHITECTURE.md](ARCHITECTURE.md).
