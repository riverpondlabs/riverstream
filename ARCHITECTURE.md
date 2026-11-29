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
record/  errors/       the batch format every log is kept in; the error codes
```

Dependencies point inward only. `store` and `engine` import no adapter and
know nothing of Kafka or SQL; `protocol/kafka` is the one package that knows
what a topic is (the engine calls it a stream) and what an error code is.

**The engine is the one caller of a Store.** A protocol that needs what only
the backend has asks the engine for it: `Principals()` hands out the
credentials a protocol administers (KIP-554), and `StorageLocation()` says
where the data is for `DescribeLogDirs`. Neither the protocol nor any other
caller reaches into the backend for an optional interface of its own, so
`Capabilities` stays between the engine and the store. The CLI's `user`
commands are the one exception, and it is a deliberate one: they administer
the storage directly, as a broker's file tools do, and open no engine.

**A protocol depends on the engine through a narrow interface, declared at
the consumer.** `protocol/kafka` names `engineAPI` itself, with the methods
it uses and no more, and `New` takes that rather than `*engine.Engine`. So a
test hands the server a stand-in, and a second protocol adapter is written
against the same narrow view without the engine growing a method for it.
The consumer group coordinator is returned as it is, being a part of the
engine rather than a backend to swap.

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
produce with one bad partition stores the others. Errors carry a code of
`errors` package, which the protocol maps to a wire code in one place,
`codeOf`, which a test holds to every code the engine has.

**Fetch budget by batch.** The first batch comes back however large, so a
reader always makes progress; every batch after it, of the same partition or
another, only while it fits in what is left of the request's bound.

**Maintenance reads a log a window at a time.** Retention and compaction
never hold a whole partition in memory. Compaction makes two passes: the
first finds where each key's latest record is, reading only offsets and keys
(`record.Batch.KeyOffsets` steps over values and headers), and the second
rewrites a window of batches at a time, packing the window's survivors
together as a whole-log rewrite would. Size retention reads batch sizes a
window at a time and keeps the newest that fit. What a pass holds is the
keys of the partition, which is what the answer needs, and not its values;
the window is `compactReadBytes`, a variable so a test can shrink it and
exercise the seams.

**The coordinator settles on read, and is woken on time.** Each group's
state is kept in memory and written whole to the backend with a version
(CAS), so that another process cannot race it. What happens with time, a
session ending or a rebalance running out, is applied whenever the
coordinator next looks at the group, and a timer makes it look when the
next of them is due. Nothing waits for a poll; a restart finds the group
where it was. The tests run in `testing/synctest` bubbles.

**One broker process to a storage.** A storage is written by the one broker
process that opened it. The SQLite backend's WAL and write lock keep a
second process from corrupting a database, and the coordinator writes each
group with a version so that a stale write is refused rather than applied,
but that is defence against an accident and not support for two writers:
the engine caches a stream's settings, forgets a stream it deleted behind
its own back, and keeps a reader's wake-ups in its own memory. A broker that
is to share a storage with another belongs on a backend built for it.

**An empty group is forgotten in its time.** A group with no member and no
committed position is deleted after `EmptyGroupTTL` (7 days, Kafka's
`offsets.retention.minutes`), so that groups clients make and abandon do
not pile up for the life of the broker. A group with positions is kept:
forgetting it would forget what a reader resumes from. A negative TTL keeps
every empty group.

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

**Shutdown is a chain, innermost first.** `Broker.Close` stops the servers,
waits for the connections to be let go, closes the engine (which stops the
coordinator's timers and answers the requests it holds), and only then
closes the storage. Nothing writes to a backend after `Close`, and a
coordinator left on its own finds the groups where the backend kept them.

**One storage, one cluster.** The backend keeps the cluster id from the
first start. A config naming another id is refused, so that a data directory
is never served as the wrong cluster by accident.

## Errors and logging

Errors are `*errors.Error` (the package, not the standard library) with a code
and a message, wrapped with `%w`; `errors.Is(err, errors.X)` from the standard
library finds a code anywhere in a chain. Files that use both import the standard
library as `stderrors`. Library code returns errors and never panics on input;
the panics there are, are programming errors (a route registered twice). Logging is `slog`, injected, and says nothing by default at info about ordinary life.

## Testing

- Every layer has table-driven unit tests; time-dependent logic uses
  `testing/synctest`.
- `store/storetest` runs every backend through the same suite.
- `config` has a test that walks every field of the broker's config: each is
  either reachable from a configuration file or named, with why, as one a
  file cannot set. A knob added to a config is decided about there rather
  than left unreachable by a user.
- `internal/kafkaclient` is a small client of the wire built on kmsg, for the
  protocol's own tests and for the command line's admin commands.
- IBM sarama is the compatibility reference, run at its default protocol
  version (2.8) and its newest (4.3): produce, consume, idempotent
  producers, admin operations, consumer groups through a rebalance, and
  SASL over TLS with an independent SCRAM client. The full franz-go module
  is not a dependency; only the standalone `pkg/kmsg` codec is. kgo (which
  `kaf` and Redpanda Console are built on) is tried by hand against the
  built binary, outside the module; `docs/compatibility.md` has what ran.
