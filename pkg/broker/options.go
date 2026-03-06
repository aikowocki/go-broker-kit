package broker

// PublishOptions holds configuration for publishing a message.
// Fields are set via PublishOption functional options.
type PublishOptions struct {
	partitionKey string
	headers      map[string]string
	priority     int
}

// SubscribeOptions holds configuration for subscribing to a topic.
// Fields are set via SubscribeOption functional options.
type SubscribeOptions struct {
	groupName     string
	fromBeginning bool
	batchSize     int
	manualAck     bool
}

// PublishOption is a functional option that configures PublishOptions.
type PublishOption func(o *PublishOptions)

// SubscribeOption is a functional option that configures SubscribeOptions.
type SubscribeOption func(o *SubscribeOptions)

// WithPartitionKey sets the partition key for message routing.
// Used by Kafka for partition selection; ignored by brokers that don't support partitioning.
func WithPartitionKey(key string) PublishOption {
	return func(o *PublishOptions) {
		o.partitionKey = key
	}
}

// WithHeaders sets custom headers on the message.
func WithHeaders(headers map[string]string) PublishOption {
	return func(o *PublishOptions) {
		o.headers = headers
	}
}

// WithPriority sets the message priority level.
// Used by RabbitMQ priority queues; ignored by brokers without priority support.
func WithPriority(priority int) PublishOption {
	return func(o *PublishOptions) {
		o.priority = priority
	}
}

// WithGroup sets the consumer group name.
// Maps to Kafka consumer group, NATS queue group, Redis Streams consumer group.
func WithGroup(name string) SubscribeOption {
	return func(o *SubscribeOptions) {
		o.groupName = name
	}
}

// WithFromBeginning configures the subscriber to read messages from the beginning.
// Maps to Kafka offset reset earliest, JetStream deliver all policy.
func WithFromBeginning() SubscribeOption {
	return func(o *SubscribeOptions) {
		o.fromBeginning = true
	}
}

// WithBatchSize sets the number of messages to consume in a single batch.
// Used by Kafka batch consume; ignored by brokers without batch support.
func WithBatchSize(batchSize int) SubscribeOption {
	return func(o *SubscribeOptions) {
		o.batchSize = batchSize
	}
}

// WithManualAck enables manual message acknowledgement.
// When enabled, the handler must explicitly Ack/Nack each message.
func WithManualAck() SubscribeOption {
	return func(o *SubscribeOptions) {
		o.manualAck = true
	}
}

// applyPublishOptions creates PublishOptions with defaults and applies all given options.
func applyPublishOptions(opts ...PublishOption) PublishOptions {
	o := PublishOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// applySubscribeOptions creates SubscribeOptions with defaults and applies all given options.
func applySubscribeOptions(opts ...SubscribeOption) SubscribeOptions {
	o := SubscribeOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
