// Package broker defines the core abstractions for working with message brokers.
package broker

import (
	"time"
)

// Message represents a broker-agnostic message that can be published and consumed
// across different messaging systems.
type Message struct {
	ID        string
	Topic     string
	Body      []byte
	Headers   map[string]string
	Metadata  map[string]string // broker-specific: offset, partition, delivery tag...
	Timestamp time.Time
}

// Acknowledgeable is implemented by messages that support explicit acknowledgement.
// Not all brokers support this (e.g. Redis Pub/Sub, core NATS are fire-and-forget).
type Acknowledgeable interface {
	Ack() error
	Nack(requeue bool) error
}
