package broker

import "context"

// Capabilities describes what features a transport supports.
type Capabilities struct {
	Acknowledgeable bool // supports Ack/Nack
	Partitioned     bool // supports partitions
	Persistent      bool // stores messages
	GroupAware      bool // supports consumer groups
}

// Subscription represents an active subscription to a topic.
// Implementations must close the Messages channel when Unsubscribe is called.
type Subscription interface {
	// Messages returns a receive-only channel of raw message bytes.
	// The channel is closed when Unsubscribe is called or the transport is shut down.
	Messages() <-chan []byte
	// Unsubscribe stops message delivery and closes the Messages channel.
	Unsubscribe() error
}

// Transport defines the low-level interface for sending and receiving raw bytes.
type Transport interface {
	// Send publishes raw bytes to the given topic. It blocks until the message
	// is accepted by the broker or the context is cancelled.
	Send(ctx context.Context, topic string, data []byte) error
	// Subscribe creates a new subscription for the given topic and returns
	// a Subscription that delivers messages through its Messages channel.
	Subscribe(ctx context.Context, topic string) (Subscription, error)
	// Connect establishes a connection to the broker. Must be called before
	// Send or Subscribe. Implementations should be safe to call multiple times.
	Connect(ctx context.Context) error
	// Close shuts down the transport and releases all resources.
	// It is idempotent — calling it more than once has no additional effect.
	Close(ctx context.Context) error
	// String returns a human-readable name for the transport (e.g., "redis-pubsub").
	String() string
	// Capabilities reports which optional features this transport supports.
	Capabilities() Capabilities
}

// AcknowledgeableTransport is an optional interface for transports that support message acknowledgement.
type AcknowledgeableTransport interface {
	Ack(ctx context.Context, messageID string) error
	Nack(ctx context.Context, messageID string, requeue bool) error
}

// PartitionedTransport is an optional interface for transports that support partitioning.
type PartitionedTransport interface {
	SendToPartition(ctx context.Context, topic string, partition int, data []byte) error
}

// GroupTransport is an optional interface for transports that support consumer groups.
type GroupTransport interface {
	JoinGroup(ctx context.Context, group string) error
	LeaveGroup(ctx context.Context, group string) error
}
