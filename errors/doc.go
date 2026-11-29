// Package errors defines the error codes the engine and the storage backends
// fail with.
//
// The engine reports failures as a Code, which names what went wrong in the
// engine's own terms: a stream is unknown, an offset is out of range, a
// consumer group member was fenced. A code carries no protocol vocabulary.
// The Kafka protocol adapter maps each code onto a Kafka error code, and so
// does every protocol adapter that follows it.
//
// Errors are created with New or Wrap and tested with errors.Is:
//
//	if errors.Is(err, errors.UnknownStream) {
//		// The stream does not exist.
//	}
//
// A new code must be added to the list in code.go and given a name there. A
// test in each protocol adapter checks that the adapter maps every code.
package errors
