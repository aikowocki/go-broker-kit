package broker

import "context"

// Handler is a function that processes an incoming message.
// Returning an error signals the broker to nack/retry the message.
type Handler func(ctx context.Context, msg *Message) error

// Publisher sends messages to a topic.
type Publisher interface {
	Publish(ctx context.Context, topic string, msg *Message, opts ...PublishOption) error
}

// Subscriber consumes messages from a topic.
type Subscriber interface {
	Subscribe(ctx context.Context, topic string, handler Handler, opts ...SubscribeOption) error
	Unsubscribe(ctx context.Context, topic string) error
}

// Broker combines publishing, subscribing, and lifecycle management.
type Broker interface {
	Publisher
	Subscriber
	Connect(ctx context.Context) error
	Close(ctx context.Context) error
	String() string // returns the broker name
	Use(middlewares ...Middleware)
}
