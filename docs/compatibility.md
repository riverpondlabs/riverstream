# Kafka compatibility

Riverstream answers the Kafka protocol at the versions a Kafka 3.9 broker
does, with a few cut on purpose. A client negotiates with `ApiVersions`, as
with any broker, and takes the newest version it and the broker both speak.

## APIs and versions

| API | Versions | Notes |
|-----|----------|-------|
| ApiVersions | 0–4 | Derived from the route table |
| SaslHandshake / SaslAuthenticate | 0–1 / 0–2 | Handshake v0's bare-token mode too |
| Metadata | 0–12 | By name; by topic id from v10; auto-creation when both sides allow |
| DescribeCluster | 0–2 | One node, which is the controller |
| DescribeTopicPartitions | 0 | Paged, with the cursor |
| Produce | 3–12 | Batches as they came; `acks=0` gets no answer; duplicates get their first offsets |
| Fetch | 4–12 | Long polling; no fetch sessions (every fetch is full; session id 0) |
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
- **No authorization, no quotas.** There are no ACLs (the APIs say
  `SECURITY_DISABLED`), and any client a listener lets in may do anything,
  including managing users' SCRAM credentials.
- **Cluster and broker settings are read-only** over the protocol. They come
  from the configuration file.
- **DeleteRecords** can cut inside a batch: Kafka keeps whole segments, this
  keeps the rest of the batch as a batch of its own. The records a client
  sees are the same.
- **DescribeGroups** tells a group that does not exist as `Dead`, with no
  error, as Kafka does since 2.x.
- A `DeleteRecords` or `ListOffsets` on a partition that does not exist is
  `UNKNOWN_TOPIC_OR_PARTITION`.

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
| The in-repo `internal/kafkaclient`, on kmsg | Every API at its edge versions, the frame header forms, error codes, SASL v0 bare tokens, shutdown draining |
| `kaf`, a franz-go (kgo) command line client | Against the built binary by hand: listing topics and consuming a topic with keys |

Not yet tested against kcat/librdkafka or the Java client, and kgo only by
hand through `kaf`; the wire format and the protocol were checked against
kmsg (generated from Kafka's own message definitions) and against the
behaviour of sarama.
