// Package record implements the batch format the log stores records in.
//
// A batch is the unit of append, read and retention: producers write whole
// batches, readers get whole batches, and retention deletes whole batches. The
// format is the Kafka record batch format (message format version 2): a fixed
// 57-byte header followed by varint-encoded records, optionally compressed as
// one block. The engine, the storage backends and the protocol adapters all
// use this package, which is why it depends on nothing else in the module.
//
// A Batch keeps the bytes it was parsed from, so a batch can be stored and
// served again without decoding its records; Records decodes them on demand.
// All decoding is bounded. A malformed or hostile batch is reported as an
// error, never as a panic or an unbounded allocation.
package record
