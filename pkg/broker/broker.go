package broker

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

// Handler is a function that processes an incoming message.
// Returning an error signals the broker to nack/retry the message.
type Handler func(ctx context.Context, msg *Message) error

type subscription struct {
	Subscription
	cancel context.CancelFunc
}

// Broker combines publishing, subscribing, and lifecycle management.
type Broker struct {
	transport     Transport
	codec         Codec
	middlewares   []Middleware
	subscriptions map[string]*subscription
	mu            sync.RWMutex
	wg            sync.WaitGroup
	onError       func(ctx context.Context, err error, msg *Message)
	closed        bool
}

// NewBroker creates a new Broker with the given transport and codec.
func NewBroker(transport Transport, codec Codec) *Broker {
	return &Broker{
		transport:     transport,
		codec:         codec,
		middlewares:   []Middleware{},
		subscriptions: make(map[string]*subscription),
	}
}

// Publish serializes the message using the configured codec and sends it to the given topic.
func (b *Broker) Publish(ctx context.Context, topic string, msg *Message, opts ...PublishOption) error {
	if b.isClosed() {
		return ErrClosed
	}
	_ = applyPublishOptions(opts...) // TODO: use publish options when specific options are implemented
	data, err := Marshal(msg, b.codec)

	if err != nil {
		return fmt.Errorf("%w: %w", ErrPublishFailed, err)
	}

	err = b.transport.Send(ctx, topic, data)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrPublishFailed, err)
	}
	return nil
}

// Subscribe registers a handler for the given topic and starts consuming messages
// in a background goroutine. The goroutine exits when the context is cancelled
// or the subscription is closed.
func (b *Broker) Subscribe(ctx context.Context, topic string, handler Handler, opts ...SubscribeOption) error {
	if b.isClosed() {
		return ErrClosed
	}

	_ = applySubscribeOptions(opts...) // TODO: use subscribe options when specific options are implemented
	b.mu.RLock()
	if _, exists := b.subscriptions[topic]; exists {
		b.mu.RUnlock()
		return fmt.Errorf("%w: %s", ErrAlreadySubscribed, topic)
	}
	b.mu.RUnlock()

	sub, err := b.transport.Subscribe(ctx, topic)
	if err != nil {
		return err
	}

	// double-check under write lock
	b.mu.Lock()
	if _, exists := b.subscriptions[topic]; exists {
		b.mu.Unlock()
		// cleanup: someone subscribed while we were waiting
		_ = sub.Unsubscribe()
		return fmt.Errorf("%w: %s", ErrAlreadySubscribed, topic)
	}
	middlewares := slices.Clone(b.middlewares)
	cancelCtx, cancel := context.WithCancel(ctx)
	b.subscriptions[topic] = &subscription{sub, cancel}
	b.mu.Unlock()

	handler = chainMiddlewares(handler, middlewares)
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for {
			select {
			case data, ok := <-sub.Messages():
				if !ok {
					return
				}
				msg, err := Unmarshal(data)
				if err != nil {
					// TODO: add structured logging for unmarshal errors or onError
					continue
				}
				if err := handler(cancelCtx, msg); err != nil {
					b.mu.RLock()
					errHandler := b.onError // копируем ссылку
					b.mu.RUnlock()
					if errHandler != nil {
						errHandler(cancelCtx, err, msg) // вызываем без лока
					}
					continue
				}

			case <-cancelCtx.Done():
				return
			}
		}
	}()

	return nil
}

// Unsubscribe cancels the consumer goroutine for the given topic and releases
// the underlying transport subscription.
func (b *Broker) Unsubscribe(ctx context.Context, topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	sub, ok := b.subscriptions[topic]
	if !ok {
		return nil
	}
	sub.cancel() // сначала перестаем обрабатывать
	// TODO: consider graceful shutdown for in-flight messages

	if err := sub.Unsubscribe(); err != nil {
		return err
	}

	delete(b.subscriptions, topic)
	return nil
}

// Connect establishes a connection to the underlying transport.
func (b *Broker) Connect(ctx context.Context) error {
	return b.transport.Connect(ctx)
}

// Close cancels all active subscriptions, waits for consumer goroutines to finish,
// and closes the underlying transport connection.
func (b *Broker) Close(ctx context.Context) error {
	b.mu.Lock()
	for _, sub := range b.subscriptions {
		sub.cancel()
	}
	b.closed = true
	clear(b.subscriptions)
	b.mu.Unlock()
	b.wg.Wait()
	return b.transport.Close(ctx)
}

// String returns the name of the underlying transport.
func (b *Broker) String() string {
	return b.transport.String()
}

// Use appends one or more middlewares to the broker's middleware chain.
// Middlewares are applied to handlers at subscription time.
func (b *Broker) Use(middlewares ...Middleware) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.middlewares = append(b.middlewares, middlewares...)
}

// OnError sets a callback that is invoked when a handler returns an error.
func (b *Broker) OnError(handler func(ctx context.Context, err error, msg *Message)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onError = handler
}

func (b *Broker) isClosed() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.closed
}
