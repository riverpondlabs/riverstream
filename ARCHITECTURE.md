# Architecture

## The shape of it

Riverstream is a broker in three independent parts, each behind a port that
swaps it out:

```
cmd/riverstream        serve, topic, cat, user: the binary, thin over the rest
      │
riverstream (root)    the facade: Config, Broker. Opens the storage, makes the
      │               engine, binds the listeners, runs and drains
      │
protocol/             Server: "speak your protocol on this connection"
  kafka/               the Kafka protocol: frames, routes, handlers, SASL
      │
engine/               streaming semantics: produce, fetch, groups, retention
  coordinator/         the consumer group protocol and committed positions
      │
store/                ports: StreamStore, LogStore, ProducerStore, GroupStore…
  sqlite/  mem/        backends. storetest/ is the suite both must pass
      │
record/  errs/         the batch format every log is kept in; the error codes
```

Dependencies point inward only. `store` and `engine` import no adapter and
know nothing of Kafka or SQL; `protocol/kafka` is the one package that knows
what a topic is (the engine calls it a stream) and what an error code is.

## Decisions

**Semantic, atomic storage operations.** A backend implements what the
engine means, not how: `Append` assigns offsets and enforces an idempotent
producer's sequence in one transaction, `PutGroup` is a compare-and-swap of
a group's state, `Truncate` moves a log's start. The business rules live
once, in the engine and in the pure logic `store` shares (such as
`CheckAppend`), and a backend only has to make each operation atomic. Small
interfaces, composed: the coordinator takes a `GroupStore` and an
`OffsetStore` and never sees a log. A new backend is a new package and a
line in a registry; `store/storetest` is what it must pass.

**Batches are the unit of storage.** The log keeps Kafka's record batch
(v2) as its one format: produced batches are stored as they came and read
back as they are, so produce does no re-encoding and fetch none. Retention
works on batch metadata, compaction rebuilds the batches it touches, and a
log cut inside a batch keeps the rest as a batch of its own. The format is
checked byte for byte against kmsg, which is generated from Kafka's own
description of it.

**One engine call, one answer.** The engine returns results per partition
and per position rather than failing whole requests, as Kafka does: a
produce with one bad partition stores the others. Errors carry an `errs`
code that the protocol maps to a wire code in one place, `codeOf`, which a
test holds to every code the engine has.

**Fetch budget by batch.** The first batch comes back however large, so a
reader always makes progress; every batch after it, of the same partition or
another, only while it fits in what is left of the request's bound.

**The coordinator settles on read, and is woken on time.** Each group's
state is kept in memory and written whole to the backend with a version
(CAS), so that another process cannot race it. What happens with time, a
session ending or a rebalance running out, is applied whenever the
coordinator next looks at the group, and a timer makes it look when the
next of them is due. Nothing waits for a poll; a restart finds the group
where it was. The tests run in `testing/synctest` bubbles.

**The protocol is a route table.** Each API is one `route`: its key, the
versions answered, and a handler typed to its request. `ApiVersions` is
derived from the table, the flexible header form (KIP-482) is probed from
kmsg per version, and nothing about what the broker speaks is written in two
places.

**Serving is the protocol package's.** `protocol.Serve` accepts, bounds the
connections, and drains on shutdown: a connection with nothing in hand is
let go at once, one with a request in hand is given time to answer it, and
the rest is cut. A `Server` is handed one connection and a context whose end
says "answer this one and return".

**One storage, one cluster.** The backend keeps the cluster id from the
first start. A config naming another id is refused, so that a data directory
is never served as the wrong cluster by accident.

## Errors and logging

Errors are `*errs.Error` with a code and a message, wrapped with `%w`;
`errors.Is(err, errs.X)` finds a code anywhere in a chain. Library code
returns errors and never panics on input; the panics there are, are
programming errors (a route registered twice). Logging is `slog`, injected,
and says nothing by default at info about ordinary life.

## Testing

- Every layer has table-driven unit tests; time-dependent logic uses
  `testing/synctest`.
- `store/storetest` runs every backend through the same suite.
- `internal/kafkaclient` is a small client of the wire built on kmsg, for the
  protocol's own tests and for the command line's admin commands.
- IBM sarama is the compatibility reference, run at its default protocol
  version (2.8) and its newest (4.3): produce, consume, idempotent
  producers, admin operations, consumer groups through a rebalance, and
  SASL over TLS with an independent SCRAM client. The full franz-go module
  is not a dependency; only the standalone `pkg/kmsg` codec is. kgo (which
  `kaf` and Redpanda Console are built on) is tried by hand against the
  built binary, outside the module; `docs/compatibility.md` has what ran.
