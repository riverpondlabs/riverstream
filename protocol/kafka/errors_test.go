package kafka

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
)

// kafkaCodes is the Kafka error code each of the engine's codes is answered
// with. A code the protocol has no match for is a server error.
var kafkaCodes = map[errors.Code]errorCode{
	errors.UnknownStream:          errUnknownTopicOrPartition,
	errors.UnknownPartition:       errUnknownTopicOrPartition,
	errors.StreamExists:           errTopicAlreadyExists,
	errors.InvalidStreamName:      errInvalidTopic,
	errors.InvalidPartitionCount:  errInvalidPartitions,
	errors.InvalidConfig:          errInvalidConfig,
	errors.InvalidArgument:        errInvalidRequest,
	errors.OffsetOutOfRange:       errOffsetOutOfRange,
	errors.RecordTooLarge:         errMessageTooLarge,
	errors.InvalidRecord:          errInvalidRecord,
	errors.CorruptRecord:          errCorruptMessage,
	errors.InvalidTimestamp:       errInvalidTimestamp,
	errors.OutOfOrderSequence:     errOutOfOrderSequence,
	errors.InvalidProducerEpoch:   errInvalidProducerEpoch,
	errors.OffsetMetadataTooLarge: errOffsetMetadataTooLarge,
	errors.UnknownGroup:           errGroupNotFound,
	errors.UnknownMember:          errUnknownMember,
	errors.IllegalGeneration:      errIllegalGeneration,
	errors.RebalanceInProgress:    errRebalanceInProgress,
	errors.FencedInstance:         errFencedInstance,
	errors.InvalidSessionTimeout:  errInvalidSessionTimeout,
	errors.GroupNotEmpty:          errNonEmptyGroup,
	errors.MemberIDRequired:       errMemberIDRequired,
	errors.InconsistentProtocol:   errInconsistentProtocol,
	errors.UnknownPrincipal:       errUnknownServerError,
	errors.Conflict:               errCoordinatorNotAvailable,
	errors.Unsupported:            errUnsupportedVersion,
	errors.Unavailable:            errUnknownServerError,
}

// Every code the engine has is answered with one of the protocol's, and
// each with the one it is meant to.
func TestCodeOf(t *testing.T) {
	if len(kafkaCodes) != len(errors.Codes) {
		t.Fatalf("the engine has %d codes and %d are mapped", len(errors.Codes), len(kafkaCodes))
	}
	for _, code := range errors.Codes {
		want, ok := kafkaCodes[code]
		if !ok {
			t.Errorf("%s has no Kafka code", code)
			continue
		}
		if got := codeOf(errors.Bare(code)); got != want {
			t.Errorf("%s is answered with %d (%s), want %d (%s)", code, got, got, want, want)
		}
		// A code wrapped in another error is found all the same.
		if got := codeOf(stderrors.Join(stderrors.New("and yet"), errors.New(code, "something"))); got != want {
			t.Errorf("%s joined with another error is answered with %d, want %d", code, got, want)
		}
	}
}

func TestCodeOfOtherErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want errorCode
	}{
		{"nothing", nil, errNone},
		{"a context that ran out", context.DeadlineExceeded, errRequestTimedOut},
		{"a context that was cancelled", context.Canceled, errRequestTimedOut},
		{"an error of the backend's own", stderrors.New("disk on fire"), errUnknownServerError},
	}
	for _, c := range cases {
		if got := codeOf(c.err); got != c.want {
			t.Errorf("%s: %d (%s), want %d (%s)", c.name, got, got, c.want, c.want)
		}
	}
	// A backend that cannot be written to is a storage error, which a
	// client reports rather than retries blind.
	if got := storageCodeOf(errors.Bare(errors.Unavailable)); got != errKafkaStorageError {
		t.Errorf("an unavailable backend in a write is %d, want %d", got, errKafkaStorageError)
	}
	if got := storageCodeOf(errors.Bare(errors.OffsetOutOfRange)); got != errOffsetOutOfRange {
		t.Errorf("a refused offset in a write is %d, want %d", got, errOffsetOutOfRange)
	}
}

// Every code the broker answers with has the name Kafka gives it, which is
// what a client prints; any other is unknown.
func TestErrorCodeString(t *testing.T) {
	for code := range codeNames {
		if got, want := code.String(), codeNames[code]; got != want {
			t.Errorf("error %d is %q, want %q", code, got, want)
		}
	}
	if got := errorCode(1234).String(); got != "UNKNOWN" {
		t.Errorf("an error code the broker never answers with is %q", got)
	}
}
