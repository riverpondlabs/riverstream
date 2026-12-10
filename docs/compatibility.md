# Kafka compatibility

Riverstream answers the Kafka protocol at the versions a Kafka 3.9 broker
does, and older ones besides: Produce and Fetch are answered from version
0, so a client of the protocol versions before record batches (Kafka 0.8 to
0.10.2, whose messages are message sets) is answered too. A deployment
whose clients are all newer may raise the floors with
`kafka.min_produce_version` and `kafka.min_fetch_version`, to what Kafka
3.9 answers at the least (3 and 4). A client negotiates with
`ApiVersions`, as with any broker, and takes the newest version it and the
broker both speak.

## APIs and versions

| API | Versions | Notes |
|-----|----------|-------|
| ApiVersions | 0–4 | Derived from the route table; a version above 4 is answered in version 0 with `UNSUPPORTED_VERSION`, as Kafka does (KIP-511), and the connection stays for the client to ask again |
| SaslHandshake / SaslAuthenticate | 0–1 / 0–2 | Handshake v0's bare-token mode too |
| Metadata | 0–12 | By name; by topic id from v10; auto-creation when both sides allow |
| DescribeCluster | 0–2 | One node, which is the controller |
| DescribeTopicPartitions | 0 | Paged, with the cursor |
| DescribeLogDirs | 0–4 | One directory, the storage's: the directory of the SQLite file, or `:memory:`; sizes are the bytes of the batches in each log, and the room is the volume's |
| Produce | 0–12 | Batches as they came; the versions before 3 carry message sets, which are turned into batches, with the codec kept; `acks=0` gets no answer; duplicates get their first offsets |
| Fetch | 0–12 | Long polling; no fetch sessions (every fetch is full; session id 0); the versions before 4 are answered with message sets written back from the batches, uncompressed |
| ListOffsets | 0–6 | By position and by timestamp |
| DeleteRecords | 0–2 | A log cut inside a batch keeps the rest of it |
| InitProducerId | 0–5 | Idempotent producers; transactional ids refused |
| CreateTopics / DeleteTopics | 0–7 / 0–6 | |
| DescribeConfigs / IncrementalAlterConfigs | 0–4 / 0–1 | Broker configs are read-only |
| FindCoordinator | 0–3 | One coordinator for every group |
| JoinGroup / SyncGroup / Heartbeat / LeaveGroup | 0–9 / 0–5 / 0–4 / 0–5 | The classic protocol, with static members |
| OffsetCommit / OffsetFetch | 0–9 / 0–9 | |
| DescribeGroups / ListGroups / DeleteGroups | 0–6 / 0–4 / 0–2 | |
| ListPartitionReassignments | 0 | Always none |
| DescribeUserScramCredentials / AlterUserScramCredentials | 0 / 0 | KIP-554 |
| DescribeACLs / CreateACLs / DeleteACLs | 0–3 | Always `SECURITY_DISABLED` |

Everything else closes the connection, as Kafka does for an API it does not
know.

## Connections

A connection carries one request at a time, as it does with Kafka: a request
is read, served whole and answered before the next one on the connection is
read. A long-polling `Fetch` is served for as long as its `max_wait_time`
allows, and until it is answered nothing behind it on the connection is even
read. Kafka keeps to the single in-flight request a connection for the same
reason, that answers come back in the order the requests went, and a client
that sends an `OffsetCommit` or a `Heartbeat` behind a `Fetch` on one
connection waits for the fetch with either broker.

Sarama does send them that way: a broker's fetches, commits and heartbeats
share its one connection, so a commit sent behind a fetch waits out the
fetch's `Consumer.Fetch.Max`, half a second by default. The wait is the
client's to shorten, with a smaller maximum on a connection that carries more
than fetches, or to avoid by giving the rest a connection of their own.

## Differences from Kafka

- **One broker.** Every partition has one leader and one replica, the node
  configured (`node_id`, 1 by default). No replication, no controller
  election, no reassignments.
- **No transactions.** `InitProducerId` with a transactional id and produce
  with one are refused with `TRANSACTIONAL_ID_AUTHORIZATION_FAILED`; the
  transaction APIs are not answered. Idempotent producers work, and a
  retried batch is answered with the offsets of its first append.
- **No next-generation groups.** `ConsumerGroupHeartbeat` and
  `ConsumerGroupDescribe` (KIP-848) are not answered; clients fall back to
  the classic protocol.
- **No fetch sessions.** Incremental fetches are answered in full. Clients
  cope, at the cost of larger responses on busy topics.
- **Topic names, not topic ids, in produce and fetch.** Produce v13 and
  Fetch v13 name topics by id; the broker answers up to v12, so clients send
  names.
- **Message sets before batches.** The versions before Produce 3 and Fetch 4
  carry the message set format the log kept before record batches (Kafka
  before 0.11). A producer of them has each message turned into a
  one-record batch, keeping its compression; a consumer of them has the
  batches written back as messages, uncompressed, without the headers the
  format has no place for. Headers are kept for the clients of the batch
  format; the two floors are raised with `kafka.min_produce_version` and
  `kafka.min_fetch_version` where they are not wanted.
- A Produce or Fetch below the configured floors is answered partition by
  partition with `UNSUPPORTED_VERSION` in the version it asked in, and the
  connection stays; a producer with `acks=0`, which reads no answer, is
  closed, as there is nothing to tell it with.
- **No general authorization, no quotas.** There are no ACLs (the APIs say
  `SECURITY_DISABLED`), and any client a listener lets in may produce and
  consume. On a listener that authenticates, the SCRAM credential APIs
  (KIP-554) are limited to the principals in its `admin_principals`; there is
  no finer-grained authorization.
- **Cluster and broker settings are read-only** over the protocol. They come
  from the configuration file.
- **DeleteRecords** can cut inside a batch: Kafka keeps whole segments, this
  keeps the rest of the batch as a batch of its own. The records a client
  sees are the same. A removal stops at the batch a read still has to give,
  as retention does; the answer's low watermark says where the log starts,
  which may be below the offset asked for.
- **DescribeGroups** tells a group that does not exist as `Dead`, with no
  error, as Kafka does since 2.x.
- A `DeleteRecords` or `ListOffsets` on a partition that does not exist is
  `UNKNOWN_TOPIC_OR_PARTITION`.
- **ApiVersions above version 4** are answered as Kafka answers them
  (KIP-511): an error 35 with the body in version 0, under the one response
  header that is never flexible. kgo, which Redpanda Console and `kaf` are
  built on, asks in version 5 first and goes on in version 4.

## Security

- SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512, with credentials in the
  broker's storage: a random salt, PBKDF2 (4096 iterations by default,
  Kafka's bounds of 4096–16384 are enforced over the wire), and two derived
  keys. PLAIN verifies against a salted key rather than a stored password.
- A failed authentication is delayed by 100ms, and an unknown user is
  answered with the same work and time as a wrong password.
- TLS 1.2 and up; the handshake is made before any protocol byte is read.
  Client certificates are not asked for and say nothing of a user.
- Channel binding in SCRAM (`p=` in the client's first message) is refused;
  clients that offer it fall back to no binding, as they do with Kafka
  without a matching mechanism (`SCRAM-SHA-256-PLUS` is not offered).
- SCRAM passwords are used as sent, with no SASLprep normalization: ASCII
  passwords interoperate with every client; passwords needing normalization
  may not.

## Clients tested

| Client | What was run |
|--------|--------------|
| IBM sarama 1.62, protocol 2.8 and 4.3 | Sync produce, consume by partition, offsets by position and time, `DeleteRecords`, `IncrementalAlterConfig`, `DescribeConfigs`, `ListPartitionReassignments`, idempotent producer, consumer group with range and sticky assignors through a second member joining and a member leaving, committed positions, group delete; SASL PLAIN and SCRAM over plain connections and TLS |
| IBM sarama 1.62, protocol 0.10.2 | Sync produce (message sets, Produce v2) and consume by partition (Fetch v2, written back as message sets); the protocol the clients of Kafka 0.10.2 speak, such as a sarama configured with `V0_10_2_1` |
| The in-repo `internal/kafkaclient`, on kmsg | Every API at its edge versions, the frame header forms, error codes, SASL v0 bare tokens, shutdown draining |
| franz-go (kgo) 1.22, the client `kaf` and Redpanda Console are built on | Against the built binary: the version 5 to 4 ApiVersions downgrade, idempotent produce with snappy, direct consuming with long polling, list offsets, a consumer group through join, sync, heartbeat, commit and leave, with the session timeout removing a member that vanished |
| Redpanda Console 3.15 (Docker image) | Cluster overview with storage sizes; topic list with sizes, partitions with watermarks, configuration; consumer group list and detail with lag; message browsing (newest, paged, record details with headers); producing a record; the live tail stream; delete records, create topic, delete group |
| `kaf`, a franz-go (kgo) command line client | Against the built binary by hand: listing topics and consuming a topic with keys |
| kafka-go (segmentio) 0.4.51 | Against the built binary: produce through a leader `Conn` and through a `Writer`, consume by `Reader` past a partition's end into idle long polls. The `Writer` holds a message up to its `BatchTimeout` (one second by default) however fast the broker acks, and the `Reader` counts the bytes a fetch hands it, which is why an empty read must be an empty payload |

Console tells security features are disabled, since there are no ACLs. Its
live tail needs the new messages page, which the environment variable
`CONSOLE_ENABLENEWTOPICMESSAGESPAGE=true` turns on (a flag of v3.12 and
later, which Console's YAML schema does not know: the strict file check
refuses it there): the legacy page, the default in 3.15, keeps new messages
back until the tail is stopped, which is Console's own issue
[#2673](https://github.com/redpanda-data/console/issues/2673); the stream
itself delivers each record within about two seconds.

Not yet tested against kcat/librdkafka or the Java client; the wire format
and the protocol were checked against kmsg (generated from Kafka's own
message definitions) and against the behaviour of sarama and kgo.
