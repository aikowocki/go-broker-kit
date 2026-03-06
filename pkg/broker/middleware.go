package broker

// Middleware wraps a Handler to add cross-cutting behavior such as
// logging, metrics, retry, or panic recovery.
type Middleware func(h Handler) Handler
