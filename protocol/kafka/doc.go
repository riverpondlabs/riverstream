// Package kafka speaks the Kafka protocol for the broker.
//
// A request is read as a frame, routed by its key to the handler of its
// kind, decoded with kmsg, and answered in kind. The handlers translate
// between the protocol's messages and the engine's: they hold no logic of
// their own, and an error of the engine is an error code of the protocol.
//
// The versions answered are Kafka's, and the broker presents itself as one
// node, which leads every partition and coordinates every consumer group.
package kafka
