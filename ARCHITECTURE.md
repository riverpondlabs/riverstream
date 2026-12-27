# Architecture

## The shape of it

Riverstream is a broker in four independent parts, each behind a port that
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
domain/               the vocabulary: streams, partitions, offsets, and the
      │               producer state a batch carries. Depends on record alone.
store/                ports: StreamStore, LogStore, ProducerStore, GroupStore…
  pebble/ sqlite/ mem/   backends. storetest/ is the suite each must pass
      │
record/  errors/       the batch format every log is kept in; the error codes
```

The core points inward: `domain` depends on nothing but `record` and
`errors`; `store` and `engine` depend on `domain`, not on an adapter; and
neither knows of Kafka or SQL. `protocol/kafka` is the one package that knows what a topic is
(the engine calls it a stream) and what a Kafka error code is.

The outer edge is deliberately not one direction. The root package is the
composition root and imports every adapter; `config` is an adapter over the
root's configuration; and the CLI's `user` commands administer the storage
directly, as a broker's file tools do, and open no engine. Those are the
exceptions, and they are stated here rather than hidden behind "inward only".

**Storage is a port, not a global.** `Config.Storage` either names a URL, an
already-open backend through `Open`, or a registry of schemes. A caller can
test a broker with its own backend without registering anything in a global.

**Protocols are a registry.** `Config.Protocols` maps a listener's protocol
name to a factory. Kafka is the built-in one; a second protocol is a factory
and a listener, not an edit to the root's switchboard.

**The engine is the caller of a Store, but not the only one.** A protocol
that needs what only the backend has asks the engine for it: `Principals()`
hands out the credentials a protocol administers (KIP-554), and
`StorageLocation()` says where the data is for `DescribeLogDirs`. The
composition root reads `Capabilities`, writes the cluster id and pings the
storage; the CLI's `user` commands administer the storage directly. Neither
the protocol nor any other caller reaches into the backend for an optional
interface of its own.

**A protocol depends on the engine through the roles it uses, declared at
the consumer.** `protocol/kafka` names `recordAPI`, `streamAPI`, `adminAPI`
and `engineAPI` itself, with the methods it uses and no more, and `New`
takes that rather than `*engine.Engine`. The consumer group coordinator is
returned through `engine.GroupCoordinator`, an interface at the engine's
edge, so the protocol does not depend on the coordinator's concrete type. A
test can hand the server a stand-in for a role, and a second protocol
adapter can be written against the same view.

## Decisions

**Semantic, atomic storage operations.** A backend implements what the
engine means, not how: `Append` assigns offsets and enforces an idempotent
producer's sequence in one transaction, `PutGroup` is a compare-and-swap of
a group's state, `Truncate` moves a log's start. The business rules live
once, in the engine and in the pure logic `domain` shares (such as
`CheckAppend`), and a backend only has to make each operation atomic. One
that has much to remove may do it in pieces, each a transaction of its own,
so long as the log is whole between them: the SQLite backend truncates a log
a piece at a time, because it has the one writer, which one long piece would
hold from every append. Small
interfaces, composed: the coordinator takes a `GroupStore` and an
`OffsetStore` and never sees a log. A new backend is a new package and a
line in a registry; `store/storetest` is what it must pass.

**Batches are the unit of storage.** The log keeps Kafka's record batch
(v2) as its one format: produced batches are stored as they came and read
back as they are, so produce does no re-encoding and fetch none. Retention
works on batch metadata, compaction rebuilds the batches it touches, and a
log cut inside a batch keeps the rest as a batch of its own. The one other
format, the message set of the protocol versions before batches, is
translated at the edges: a producer of those versions has its messages
turned into batches, and a consumer of them has the batches written back as
messages (`record/messageset.go`). The format is
checked byte for byte against kmsg, which is generated from Kafka's own
description of it.

**One engine call, one answer.** The engine returns results per partition
and per position rather than failing whole requests, as Kafka does: a
produce with one bad partition stores the others. Errors carry a code of
`errors` package, which the protocol maps to a wire code in one place,
`codeOf`, which a test holds to every code the engine has.

**Fetch budget by batch.** The first batch comes back however large, so a
reader always makes progress; every batch after it, of the same partition or
another, only while it fits in what is left of the request's bound. A round
looks first at where every partition's log is, in one query, and a partition
whose offset is at its log's end is not read: its watermarks are its whole
answer. What the others are read for is worked out from where each batch
reaches and how large it is (`Extents`, which reads no record), so that a
partition is read for the batches the round gives back and no more.

**Maintenance reads a log a window at a time.** Retention and compaction
never hold a whole partition in memory. Compaction makes two passes: the
first finds where each key's latest record is, reading only offsets and keys
(`record.Batch.KeyOffsets` steps over values and headers), and the second
rewrites a window of batches at a time, packing the window's survivors
together as a whole-log rewrite would. A compacted partition is compacted
again only once it has taken as many records as the last pass left it, which
is Kafka's `min.cleanable.dirty.ratio` of a half; where the last pass left it
is the engine's own memory, and a restart loses it at the cost of one pass.
Size retention walks the batches back from the end, a window at a time
(`ExtentsBefore`: where each batch reaches and how large it is, and no
record), and keeps the newest that fit, so that it looks no further back
than what it keeps. What a pass holds is the
keys of the partition, which is what the answer needs, and not its values;
the window is `compactReadBytes`, a variable so a test can shrink it and
exercise the seams.

**A read's plan is kept from maintenance.** What a read is to give is kept
where it is, from the batch the read is at until the answer is closed.
Retention, compaction and `DeleteRecords` ask where the lowest such hold is
before they move a log's start or rewrite a window, and stop before the batch
it names. The question and the rewrite are taken under a per-partition lock
that a read takes for reading from before it registers its hold until it has
planned what it gives, so a hold registered while a rewrite is between
windows is either seen by the next window or waits for the rewrite and plans
over the log as it is left. An explicit `DeleteRecords` is held back the same
way; its answer's low watermark says where the log actually starts, which may
be below the offset asked for.

**A stream's log is a file of its own.** The catalog database (`PATH`) holds
what is small and broker-wide — streams, their configuration, consumer groups
and committed offsets, producer IDs, users and settings — while each stream's
log lives in `PATH.streams/<stream-uuid>.db`, created on first use. Deleting a
stream removes its catalog row and unlinks its file, giving the disk space back
immediately without holding other streams' writes. Open stream files are kept
in an LRU pool (`max_open_streams`, `stream_idle_timeout`), and a wide read,
one that walks many streams' files, opens idle files only for the call.

**Where a log is, is remembered and not asked of its file.** Every round of
fetches asks where every partition it names is, and most of the answers are
that nothing was appended since. Asked of the files, that opened a stream's
file on every look at a stream whose file the pool did not keep open, which
is what polling more streams than `max_open_streams` cost. The SQLite backend
remembers each partition's watermarks: they are read from the stream's file
the first time they are asked for, and what is remembered of a stream is
dropped as soon as a write commits to its file — before the writer is told
its write is done — so that the next look reads the file again. What is
remembered is never ahead of a file, and a poll of a stream that nothing is
written to opens none. A file that is opened to be read is not written to:
its schema's version is looked at in a read, and its WAL is folded into it
at close only when the file was written to since it was opened.

**What deletion leaves, a vacuum gives back in the broker's idle moments.**
Deleting records within a stream frees pages of its file for reuse, and the
file stays as large as it grew to hold them. A backend that can give the room
back implements `VacuumStore`, and the engine vacuums each file that holds
enough reclaimable room once the broker has gone long enough without a produce,
on its own ticker and counted beside the maintenance loop's work; the
operations endpoint's one command, `POST /vacuum`, runs on every file with
reclaimable room however busy the broker is. While one stream's file is
rewritten, appends to other streams do not wait. A rewrite holds no
transaction: it runs on the file's write connection as a checkpoint does.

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
its own back, keeps a reader's wake-ups in its own memory, and remembers
where compaction last left each partition; the store remembers each
partition's watermarks. A broker that
is to share a storage with another belongs on a backend built for it.

**A log that outgrows a file goes to Pebble.** The same port is served by a
log-structured store, for a broker that writes more than SQLite takes in
stride. Every record of a stream is under the stream's id, so a stream
deleted is a range deleted, whatever it holds. A batch is a header kept
beside its bytes, so that finding an offset or a timestamp, and telling
where the batches reach (`Extents`), read headers alone; a read at the end of
a long log costs what a read at its start does. A method is one batch of
writes, applied whole or not at all. What a deletion leaves is given back as
the store compacts, so there is no `VacuumStore` and an idle vacuum leaves it
alone: nothing is reclaimable that compaction has not taken. What it gives up
is the file: a store is a directory, held by the one process that opened it,
and read by no tool but the broker's.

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
let go at once, one with a request in hand is given `DrainFor` to answer it,
and then the server's `Cut` is called and the connection is closed. `Cut` is
what ends work a handler holds that does not touch its connection, such as a
fetch waiting on a store. TLS handshakes happen in a connection's own
goroutine, after it is admitted, so a client that cannot handshake holds up
no other. A `Server` is handed one connection and a context whose end says
"answer this one and return".

**Shutdown is a chain, and it is bounded.** `Broker.Close` stops the
servers, waits for the connections to be let go, closes the engine (which
stops the coordinator's timers and answers the requests it holds, including
long fetches), and only then closes the storage. `Broker.Run` returns the
first listener failure rather than an unexplained stop. Nothing writes to a
backend after `Close`, and a coordinator left on its own finds the groups
where the backend kept them.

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
- `TestDependencyDirection` reads the import graph from `go list` and holds
  the layers to this document; CI additionally fuzzes the record codec and
  runs `govulncheck`.
- IBM sarama is the compatibility reference, run at its default protocol
  version (2.8), its newest (4.3), and its oldest (0.10.2, whose producers
  send message sets): produce, consume, idempotent
  producers, admin operations, consumer groups through a rebalance, and
  SASL over TLS with an independent SCRAM client. The full franz-go module
  is not a dependency; only the standalone `pkg/kmsg` codec is. kgo (which
  `kaf` and Redpanda Console are built on) is tried by hand against the
  built binary, outside the module; `docs/compatibility.md` has what ran.
