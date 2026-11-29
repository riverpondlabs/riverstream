package kafka

import (
	"context"
	"errors"

	"github.com/riverpondlabs/riverstream/errs"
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
	case errors.Is(err, errs.UnknownStream), errors.Is(err, errs.UnknownPartition):
		return errUnknownTopicOrPartition
	case errors.Is(err, errs.StreamExists):
		return errTopicAlreadyExists
	case errors.Is(err, errs.InvalidStreamName):
		return errInvalidTopic
	case errors.Is(err, errs.InvalidPartitionCount):
		return errInvalidPartitions
	case errors.Is(err, errs.InvalidConfig):
		return errInvalidConfig
	case errors.Is(err, errs.InvalidArgument):
		return errInvalidRequest
	case errors.Is(err, errs.OffsetOutOfRange):
		return errOffsetOutOfRange
	case errors.Is(err, errs.RecordTooLarge):
		return errMessageTooLarge
	case errors.Is(err, errs.InvalidRecord):
		return errInvalidRecord
	case errors.Is(err, errs.CorruptRecord):
		return errCorruptMessage
	case errors.Is(err, errs.InvalidTimestamp):
		return errInvalidTimestamp
	case errors.Is(err, errs.OutOfOrderSequence):
		return errOutOfOrderSequence
	case errors.Is(err, errs.InvalidProducerEpoch):
		return errInvalidProducerEpoch
	case errors.Is(err, errs.OffsetMetadataTooLarge):
		return errOffsetMetadataTooLarge
	case errors.Is(err, errs.UnknownGroup):
		return errGroupNotFound
	case errors.Is(err, errs.UnknownMember):
		return errUnknownMember
	case errors.Is(err, errs.IllegalGeneration):
		return errIllegalGeneration
	case errors.Is(err, errs.RebalanceInProgress):
		return errRebalanceInProgress
	case errors.Is(err, errs.FencedInstance):
		return errFencedInstance
	case errors.Is(err, errs.InvalidSessionTimeout):
		return errInvalidSessionTimeout
	case errors.Is(err, errs.GroupNotEmpty):
		return errNonEmptyGroup
	case errors.Is(err, errs.MemberIDRequired):
		return errMemberIDRequired
	case errors.Is(err, errs.InconsistentProtocol):
		return errInconsistentProtocol
	case errors.Is(err, errs.Unsupported):
		return errUnsupportedVersion
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return errRequestTimedOut
	case errors.Is(err, errs.Conflict):
		return errCoordinatorNotAvailable
	default:
		return errUnknownServerError
	}
}

// storageCodeOf is codeOf for a write to the log. A backend that cannot be
// written to is a storage error, which a client reports rather than retries
// blind.
func storageCodeOf(err error) errorCode {
	if errors.Is(err, errs.Unavailable) {
		return errKafkaStorageError
	}
	return codeOf(err)
}
