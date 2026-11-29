package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/riverpondlabs/riverstream/errs"
)

// kafkaCodes is the Kafka error code each of the engine's codes is answered
// with. A code the protocol has no match for is a server error.
var kafkaCodes = map[errs.Code]errorCode{
	errs.UnknownStream:          errUnknownTopicOrPartition,
	errs.UnknownPartition:       errUnknownTopicOrPartition,
	errs.StreamExists:           errTopicAlreadyExists,
	errs.InvalidStreamName:      errInvalidTopic,
	errs.InvalidPartitionCount:  errInvalidPartitions,
	errs.InvalidConfig:          errInvalidConfig,
	errs.InvalidArgument:        errInvalidRequest,
	errs.OffsetOutOfRange:       errOffsetOutOfRange,
	errs.RecordTooLarge:         errMessageTooLarge,
	errs.InvalidRecord:          errInvalidRecord,
	errs.CorruptRecord:          errCorruptMessage,
	errs.InvalidTimestamp:       errInvalidTimestamp,
	errs.OutOfOrderSequence:     errOutOfOrderSequence,
	errs.InvalidProducerEpoch:   errInvalidProducerEpoch,
	errs.OffsetMetadataTooLarge: errOffsetMetadataTooLarge,
	errs.UnknownGroup:           errGroupNotFound,
	errs.UnknownMember:          errUnknownMember,
	errs.IllegalGeneration:      errIllegalGeneration,
	errs.RebalanceInProgress:    errRebalanceInProgress,
	errs.FencedInstance:         errFencedInstance,
	errs.InvalidSessionTimeout:  errInvalidSessionTimeout,
	errs.GroupNotEmpty:          errNonEmptyGroup,
	errs.MemberIDRequired:       errMemberIDRequired,
	errs.InconsistentProtocol:   errInconsistentProtocol,
	errs.UnknownPrincipal:       errUnknownServerError,
	errs.Conflict:               errCoordinatorNotAvailable,
	errs.Unsupported:            errUnsupportedVersion,
	errs.Unavailable:            errUnknownServerError,
}

// Every code the engine has is answered with one of the protocol's, and
// each with the one it is meant to.
func TestCodeOf(t *testing.T) {
	if len(kafkaCodes) != len(errs.Codes) {
		t.Fatalf("the engine has %d codes and %d are mapped", len(errs.Codes), len(kafkaCodes))
	}
	for _, code := range errs.Codes {
		want, ok := kafkaCodes[code]
		if !ok {
			t.Errorf("%s has no Kafka code", code)
			continue
		}
		if got := codeOf(errs.Bare(code)); got != want {
			t.Errorf("%s is answered with %d (%s), want %d (%s)", code, got, got, want, want)
		}
		// A code wrapped in another error is found all the same.
		if got := codeOf(errors.Join(errors.New("and yet"), errs.New(code, "something"))); got != want {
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
		{"an error of the backend's own", errors.New("disk on fire"), errUnknownServerError},
	}
	for _, c := range cases {
		if got := codeOf(c.err); got != c.want {
			t.Errorf("%s: %d (%s), want %d (%s)", c.name, got, got, c.want, c.want)
		}
	}
	// A backend that cannot be written to is a storage error, which a
	// client reports rather than retries blind.
	if got := storageCodeOf(errs.Bare(errs.Unavailable)); got != errKafkaStorageError {
		t.Errorf("an unavailable backend in a write is %d, want %d", got, errKafkaStorageError)
	}
	if got := storageCodeOf(errs.Bare(errs.OffsetOutOfRange)); got != errOffsetOutOfRange {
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
