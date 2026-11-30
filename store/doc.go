// Package store is the port through which the engine persists a log: its
// streams, the records in them, consumer groups, committed offsets and users.
//
// The engine is the only caller of a Store, and it is written against this
// package alone. It does not know whether a backend is a database, a set of
// files or memory, so a backend can be replaced without touching the engine.
// A backend is written against this package too: package storetest holds a
// suite of tests that every backend must pass, and store/mem is a small
// backend that serves as the reference for the others.
//
// Each method is atomic: it happens in whole or not at all, and a caller
// never sees another caller's method half done. One licence is given to a
// method with much to remove, Truncate: it may work in pieces, each a
// transaction of its own, so long as the log is whole between them and a
// later call finishes the work. Beyond that the engine makes
// no assumption about a backend. In particular it does not assume that two
// methods happen together, so it sequences them itself where order matters,
// and it uses the version on a group record to detect that state changed
// between a read and a write.
//
// A backend fails with the codes in package errors. An I/O failure is wrapped
// in errors.Unavailable; a request the engine should not have made, such as an
// offset outside the log, gets the code that names it.
package store
