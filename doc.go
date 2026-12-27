// Package riverstream is a message broker over an embedded store, SQLite by
// default, that speaks the Apache Kafka protocol. It is built for tests and
// local data lake sidecars: small enough to embed in a test binary, and
// compatible with the Kafka clients an application already uses.
//
// The broker is assembled from three independent parts. The storage port
// (package store) persists streams, records, consumer groups and users; the
// engine (package engine) implements the streaming semantics on top of it;
// and a protocol adapter (package protocol/kafka) translates a wire protocol
// into engine calls. Nothing in the engine knows about Kafka or SQLite, so
// either can be replaced without touching the other.
//
// The simplest broker runs in-process and keeps everything in memory:
//
//	cfg := riverstream.DefaultConfig()
//	cfg.Storage.URL = "memory://"
//	cfg.Listeners = []riverstream.Listener{{Protocol: "kafka", Addr: "127.0.0.1:0"}}
//	b, err := riverstream.New(cfg)
//	if err != nil {
//		return err
//	}
//	defer b.Close()
//	go b.Run(ctx)
//	addr := b.KafkaAddr() // hand this to a Kafka client
package riverstream
