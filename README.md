# riverstream

Riverstream is a SQLite-backed, Kafka-compatible message broker for tests and
local data lake sidecars: one static binary, one file of storage, and the
Kafka clients an application already uses.

```sh
go run ./cmd/riverstream serve                 # listens on 127.0.0.1:9092, keeps riverstream.db
go run ./cmd/riverstream topic create orders   # over the Kafka protocol
printf 'a=1\nb=2\n' | go run ./cmd/riverstream cat produce orders --key-separator =
go run ./cmd/riverstream cat consume orders
```

Any Kafka client works against it the same way, at `127.0.0.1:9092`:

```sh
kcat -b 127.0.0.1:9092 -C -t orders -o earliest
```

## Running it

```
riverstream serve [-config FILE] [-storage URL] [-addr HOST:PORT]
                   [-admin-addr HOST:PORT] [-cluster-id ID] [-log-level LEVEL]
```

Every flag is also an environment variable (`-addr` is `RIVERSTREAM_ADDR`,
and so on), and every setting can come from a YAML file. The defaults, the
file, the environment and the command line are applied in that order, each
overriding the last. `riverstream.yaml` in the working directory is read when
no file is named.

```yaml
storage:
  url: sqlite:/var/lib/riverstream/db
cluster_id: my-cluster
node_id: 1
engine:
  default_partitions: 3
  auto_create_topics: true
  max_message_bytes: 1048576
listeners:
  - name: clients
    addr: 0.0.0.0:9092
    advertised: broker:9092      # what clients are told of, behind a proxy
    max_connections: 1000
    tls:
      cert: /etc/riverstream/tls.crt
      key: /etc/riverstream/tls.key
    auth:
      mechanisms: [SCRAM-SHA-256, SCRAM-SHA-512]
  - name: local                 # plain, and open to anyone on the host
    addr: 127.0.0.1:9093
admin:
  addr: 127.0.0.1:9100
log:
  level: info
```

Storage is `sqlite:PATH` (WAL mode, one writer, safe for one broker process)
or `memory://` for a broker that keeps nothing. The storage keeps the
cluster's id from its first start; a config naming another id is refused.

### Security

- **TLS**: give a listener `tls.cert` and `tls.key` (PEM). The handshake is
  made before the protocol reads a byte; TLS 1.2 is the oldest served.
- **SASL**: PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512, by a listener's
  `auth.mechanisms`. Users are kept in the broker's storage, with a salt and
  PBKDF2 at 4096 iterations or more; PLAIN checks a salted key too, so no
  password is stored. Use PLAIN over TLS alone.

  ```sh
  riverstream user add alice                      # every mechanism; asks for the password
  riverstream user add bob -mechanism PLAIN -storage sqlite:/var/lib/riverstream/db
  riverstream user list
  riverstream user delete alice -mechanism SCRAM-SHA-512
  ```

  A user made while the broker serves is let in from then on. Kafka admin
  clients manage SCRAM credentials over the wire as well, with the
  `AlterUserScramCredentials` and `DescribeUserScramCredentials` APIs.

There is no authorization: anyone a listener lets in can do everything.
Bind authenticated listeners to the networks that should reach them.

### Operations endpoint

With `admin.addr` set, the broker serves:

| Path       | What it says                                             |
|------------|----------------------------------------------------------|
| `/healthz` | `ok` while the storage answers, 503 otherwise           |
| `/stats`   | JSON: version, cluster, listeners, streams, groups, counts |
| `/metrics` | Prometheus: connections, requests and bytes by API      |

### Docker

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

`Broker.Engine()` and `Broker.Store()` give the engine and the storage to a
caller that would rather do in process what a client does over the wire.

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
