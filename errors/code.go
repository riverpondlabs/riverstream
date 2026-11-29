package errors

// Code names what went wrong. Its zero value is not a code: it is what Of
// returns for an error that carries none.
type Code uint8

// The error codes, grouped by the part of the system that raises them.
const (
	// Streams.
	UnknownStream         Code = iota + 1 // A stream does not exist.
	UnknownPartition                      // A partition of a stream does not exist.
	StreamExists                          // A stream with the same name already exists.
	InvalidStreamName                     // A stream name is not acceptable.
	InvalidPartitionCount                 // A number of partitions is not acceptable.
	InvalidConfig                         // A configuration entry or its value is not acceptable.

	// Requests and records.
	InvalidArgument        // A request is not well formed.
	OffsetOutOfRange       // An offset lies outside a partition's log.
	RecordTooLarge         // A batch is larger than the stream allows.
	InvalidRecord          // A batch is malformed, or conflicts with the stream's configuration.
	CorruptRecord          // A batch failed its checksum, or could not be read back once stored.
	InvalidTimestamp       // A record timestamp is not acceptable.
	OutOfOrderSequence     // An idempotent producer sent a batch that does not continue its sequence.
	InvalidProducerEpoch   // An idempotent producer sent a batch with an epoch it has superseded.
	OffsetMetadataTooLarge // A committed offset carries more metadata than allowed.

	// Consumer groups and users.
	UnknownGroup          // A consumer group does not exist.
	UnknownMember         // A consumer group has no member with that id.
	IllegalGeneration     // A request names a generation the consumer group has left.
	RebalanceInProgress   // The consumer group is rebalancing.
	FencedInstance        // A static member was replaced by a newer instance with the same id.
	InvalidSessionTimeout // A session timeout is outside the allowed range.
	GroupNotEmpty         // The consumer group still has members.
	MemberIDRequired      // A new member has to join again with the id the coordinator gave it.
	InconsistentProtocol  // A member's protocols have none in common with the rest of the group's.
	UnknownPrincipal      // A user has no credential for a mechanism.

	// Storage.
	Conflict    // The state a write was built on has changed since it was read.
	Unsupported // The backend, or its configuration, does not support the operation.
	Unavailable // The backend cannot serve the request, such as after an I/O failure.
)

// codeNames are the names of the codes, indexed by the code. Codes start at
// one, so the first entry is the name of no code.
var codeNames = [...]string{
	"",
	"unknown stream",
	"unknown partition",
	"stream exists",
	"invalid stream name",
	"invalid partition count",
	"invalid configuration",
	"invalid argument",
	"offset out of range",
	"record too large",
	"invalid record",
	"corrupt record",
	"invalid timestamp",
	"out of order sequence",
	"invalid producer epoch",
	"offset metadata too large",
	"unknown group",
	"unknown member",
	"illegal generation",
	"rebalance in progress",
	"fenced instance",
	"invalid session timeout",
	"group not empty",
	"member id required",
	"inconsistent protocol",
	"unknown principal",
	"conflict",
	"unsupported",
	"unavailable",
}

// String returns the code's name, such as "unknown stream".
func (c Code) String() string {
	if int(c) < len(codeNames) {
		return codeNames[c]
	}
	return "invalid code"
}

// Error makes a Code an error, so that it can serve as a sentinel:
// errors.Is(err, errors.UnknownStream) reports whether err carries that code.
func (c Code) Error() string {
	return c.String()
}

// Codes are all the codes, in order. A protocol adapter's test lists what it
// maps each one to.
var Codes = [...]Code{
	UnknownStream,
	UnknownPartition,
	StreamExists,
	InvalidStreamName,
	InvalidPartitionCount,
	InvalidConfig,
	InvalidArgument,
	OffsetOutOfRange,
	RecordTooLarge,
	InvalidRecord,
	CorruptRecord,
	InvalidTimestamp,
	OutOfOrderSequence,
	InvalidProducerEpoch,
	OffsetMetadataTooLarge,
	UnknownGroup,
	UnknownMember,
	IllegalGeneration,
	RebalanceInProgress,
	FencedInstance,
	InvalidSessionTimeout,
	GroupNotEmpty,
	MemberIDRequired,
	InconsistentProtocol,
	UnknownPrincipal,
	Conflict,
	Unsupported,
	Unavailable,
}
