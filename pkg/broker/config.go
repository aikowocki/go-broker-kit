package broker

type Driver string

const (
	Kafka         Driver = "kafka"
	RabbitMQ      Driver = "rabbitmq"
	NATS          Driver = "nats"
	NATSJetStream Driver = "nats-jetstream"
	Redis         Driver = "redis"
	RedisStreams  Driver = "redis-streams"
)

type Config struct {
	Driver Driver
}

func New(cfg *Config) (Broker, error) {
	switch cfg.Driver {
	case Kafka:
		return nil, ErrFeatureNotSupported
	case RabbitMQ:
		return nil, ErrFeatureNotSupported
	case NATS:
		return nil, ErrFeatureNotSupported
	case NATSJetStream:
		return nil, ErrFeatureNotSupported
	case Redis:
		return nil, ErrFeatureNotSupported
	case RedisStreams:
		return nil, ErrFeatureNotSupported
	default:
		return nil, ErrUnknownDriver
	}
}
