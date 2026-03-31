package broker

import "sync"

// Driver identifies the message broker implementation (e.g., "kafka", "redis").
type Driver string

const (
	Kafka         Driver = "kafka"
	RabbitMQ      Driver = "rabbitmq"
	NATS          Driver = "nats"
	NATSJetStream Driver = "nats-jetstream"
	Redis         Driver = "redis"
	RedisStreams  Driver = "redis-streams"
)

// Config holds the broker configuration including driver selection,
// codec type, and driver-specific settings.
type Config struct {
	Driver Driver      `yaml:"driver"`
	Codec  CodecType   `yaml:"codec"`
	Redis  RedisConfig `yaml:"redis"`
}

// RedisConfig holds connection settings for Redis-based transports.
type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

var registry = make(map[Driver]func(*Config) (*Broker, error))
var registryMu sync.Mutex

// Register adds a driver factory to the global registry.
// It is safe for concurrent use.
func Register(driver Driver, factory func(*Config) (*Broker, error)) {
	registryMu.Lock()
	registry[driver] = factory
	registryMu.Unlock()
}

// New creates a Broker using the driver specified in the config.
// Returns ErrUnknownDriver if the driver has not been registered.
func New(cfg *Config) (*Broker, error) {
	registryMu.Lock()
	factory, ok := registry[cfg.Driver]
	registryMu.Unlock()
	if !ok {
		return nil, ErrUnknownDriver
	}
	return factory(cfg)
}
