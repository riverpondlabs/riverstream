package kafka

import (
	"context"
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/errors"
)

// errorCode is an error code, as a Kafka response carries it.
type errorCode int16

// The error codes the broker answers with. They are Kafka's, and its clients
// know them by their numbers.
const (
	errNone                     errorCode = 0
	errUnknownServerError       errorCode = -1
	errOffsetOutOfRange         errorCode = 1
	errCorruptMessage           errorCode = 2
	errUnknownTopicOrPartition  errorCode = 3
	errRequestTimedOut          errorCode = 7
	errMessageTooLarge          errorCode = 10
	errOffsetMetadataTooLarge   errorCode = 12
	errCoordinatorNotAvailable  errorCode = 15
	errInvalidTopic             errorCode = 17
	errInvalidRequiredAcks      errorCode = 21
	errIllegalGeneration        errorCode = 22
	errInconsistentProtocol     errorCode = 23
	errUnknownMember            errorCode = 25
	errInvalidSessionTimeout    errorCode = 26
	errRebalanceInProgress      errorCode = 27
	errClusterAuthorization     errorCode = 29
	errInvalidTimestamp         errorCode = 32
	errUnsupportedSASL          errorCode = 33
	errIllegalSASLState         errorCode = 34
	errUnsupportedVersion       errorCode = 35
	errTopicAlreadyExists       errorCode = 36
	errInvalidPartitions        errorCode = 37
	errInvalidReplicationFactor errorCode = 38
	errInvalidReplicaAssignment errorCode = 39
	errInvalidConfig            errorCode = 40
	errInvalidRequest           errorCode = 42
	errOutOfOrderSequence       errorCode = 45
	errDuplicateSequence        errorCode = 46
	errInvalidProducerEpoch     errorCode = 47
	errTransactionalIDFailed    errorCode = 53
	errSecurityDisabled         errorCode = 54
	errKafkaStorageError        errorCode = 56
	errSASLFailed               errorCode = 58
	errUnknownProducerID        errorCode = 59
	errNonEmptyGroup            errorCode = 68
	errGroupNotFound            errorCode = 69
	errMemberIDRequired         errorCode = 79
	errFencedInstance           errorCode = 82
	errInvalidRecord            errorCode = 87
	errUnstableOffsetCommit     errorCode = 88
	errUnknownTopicID           errorCode = 100
	errResourceNotFound         errorCode = 91
	errDuplicateResource        errorCode = 92
)

// codeNames are the error codes' names, which are what Kafka calls them.
var codeNames = map[errorCode]string{
	errNone:                     "NONE",
	errUnknownServerError:       "UNKNOWN_SERVER_ERROR",
	errOffsetOutOfRange:         "OFFSET_OUT_OF_RANGE",
	errCorruptMessage:           "CORRUPT_MESSAGE",
	errUnknownTopicOrPartition:  "UNKNOWN_TOPIC_OR_PARTITION",
	errRequestTimedOut:          "REQUEST_TIMED_OUT",
	errMessageTooLarge:          "MESSAGE_TOO_LARGE",
	errOffsetMetadataTooLarge:   "OFFSET_METADATA_TOO_LARGE",
	errCoordinatorNotAvailable:  "COORDINATOR_NOT_AVAILABLE",
	errInvalidTopic:             "INVALID_TOPIC_EXCEPTION",
	errInvalidRequiredAcks:      "INVALID_REQUIRED_ACKS",
	errIllegalGeneration:        "ILLEGAL_GENERATION",
	errInconsistentProtocol:     "INCONSISTENT_GROUP_PROTOCOL",
	errUnknownMember:            "UNKNOWN_MEMBER_ID",
	errInvalidSessionTimeout:    "INVALID_SESSION_TIMEOUT",
	errRebalanceInProgress:      "REBALANCE_IN_PROGRESS",
	errClusterAuthorization:     "CLUSTER_AUTHORIZATION_FAILED",
	errInvalidTimestamp:         "INVALID_TIMESTAMP",
	errUnsupportedSASL:          "UNSUPPORTED_SASL_MECHANISM",
	errIllegalSASLState:         "ILLEGAL_SASL_STATE",
	errUnsupportedVersion:       "UNSUPPORTED_VERSION",
	errTopicAlreadyExists:       "TOPIC_ALREADY_EXISTS",
	errInvalidPartitions:        "INVALID_PARTITIONS",
	errInvalidReplicationFactor: "INVALID_REPLICATION_FACTOR",
	errInvalidReplicaAssignment: "INVALID_REPLICA_ASSIGNMENT",
	errInvalidConfig:            "INVALID_CONFIG",
	errInvalidRequest:           "INVALID_REQUEST",
	errOutOfOrderSequence:       "OUT_OF_ORDER_SEQUENCE_NUMBER",
	errDuplicateSequence:        "DUPLICATE_SEQUENCE_NUMBER",
	errInvalidProducerEpoch:     "INVALID_PRODUCER_EPOCH",
	errTransactionalIDFailed:    "TRANSACTIONAL_ID_AUTHORIZATION_FAILED",
	errSecurityDisabled:         "SECURITY_DISABLED",
	errKafkaStorageError:        "KAFKA_STORAGE_ERROR",
	errSASLFailed:               "SASL_AUTHENTICATION_FAILED",
	errUnknownProducerID:        "UNKNOWN_PRODUCER_ID",
	errNonEmptyGroup:            "NON_EMPTY_GROUP",
	errGroupNotFound:            "GROUP_ID_NOT_FOUND",
	errMemberIDRequired:         "MEMBER_ID_REQUIRED",
	errFencedInstance:           "FENCED_INSTANCE_ID",
	errInvalidRecord:            "INVALID_RECORD",
	errUnstableOffsetCommit:     "UNSTABLE_OFFSET_COMMIT",
	errUnknownTopicID:           "UNKNOWN_TOPIC_ID",
	errResourceNotFound:         "RESOURCE_NOT_FOUND",
	errDuplicateResource:        "DUPLICATE_RESOURCE",
}

// String returns the code's name, as Kafka calls it.
func (c errorCode) String() string {
	if name, ok := codeNames[c]; ok {
		return name
	}
	return "UNKNOWN"
}

// codeOf gives an error of the engine its error code. An error that carries
// no code of its own, such as one from the backend, is a server error: it is
// not the client's doing, and there is nothing for it to do but retry.
func codeOf(err error) errorCode {
	switch {
	case err == nil:
		return errNone
	case stderrors.Is(err, errors.UnknownStream), stderrors.Is(err, errors.UnknownPartition):
		return errUnknownTopicOrPartition
	case stderrors.Is(err, errors.StreamExists):
		return errTopicAlreadyExists
	case stderrors.Is(err, errors.InvalidStreamName):
		return errInvalidTopic
	case stderrors.Is(err, errors.InvalidPartitionCount):
		return errInvalidPartitions
	case stderrors.Is(err, errors.InvalidConfig):
		return errInvalidConfig
	case stderrors.Is(err, errors.InvalidArgument):
		return errInvalidRequest
	case stderrors.Is(err, errors.OffsetOutOfRange):
		return errOffsetOutOfRange
	case stderrors.Is(err, errors.RecordTooLarge):
		return errMessageTooLarge
	case stderrors.Is(err, errors.InvalidRecord):
		return errInvalidRecord
	case stderrors.Is(err, errors.CorruptRecord):
		return errCorruptMessage
	case stderrors.Is(err, errors.InvalidTimestamp):
		return errInvalidTimestamp
	case stderrors.Is(err, errors.OutOfOrderSequence):
		return errOutOfOrderSequence
	case stderrors.Is(err, errors.InvalidProducerEpoch):
		return errInvalidProducerEpoch
	case stderrors.Is(err, errors.OffsetMetadataTooLarge):
		return errOffsetMetadataTooLarge
	case stderrors.Is(err, errors.UnknownGroup):
		return errGroupNotFound
	case stderrors.Is(err, errors.UnknownMember):
		return errUnknownMember
	case stderrors.Is(err, errors.IllegalGeneration):
		return errIllegalGeneration
	case stderrors.Is(err, errors.RebalanceInProgress):
		return errRebalanceInProgress
	case stderrors.Is(err, errors.FencedInstance):
		return errFencedInstance
	case stderrors.Is(err, errors.InvalidSessionTimeout):
		return errInvalidSessionTimeout
	case stderrors.Is(err, errors.GroupNotEmpty):
		return errNonEmptyGroup
	case stderrors.Is(err, errors.MemberIDRequired):
		return errMemberIDRequired
	case stderrors.Is(err, errors.InconsistentProtocol):
		return errInconsistentProtocol
	case stderrors.Is(err, errors.Unsupported):
		return errUnsupportedVersion
	case stderrors.Is(err, context.DeadlineExceeded), stderrors.Is(err, context.Canceled):
		return errRequestTimedOut
	case stderrors.Is(err, errors.Conflict):
		// The conflicts a client is told of are a consumer group's,
		// which another writer changed: its request is for a
		// coordinator's client to retry. A read whose log changed under
		// it fails the same way, but never reaches an answer: the
		// answer's connection ends instead.
		return errCoordinatorNotAvailable
	default:
		return errUnknownServerError
	}
}

// storageCodeOf is codeOf for a write to the log. A backend that cannot be
// written to is a storage error, which a client reports rather than retries
// blind.
func storageCodeOf(err error) errorCode {
	if stderrors.Is(err, errors.Unavailable) {
		return errKafkaStorageError
	}
	return codeOf(err)
}
