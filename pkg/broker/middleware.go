package broker

// Middleware wraps a Handler to add cross-cutting behavior such as
// logging, metrics, retry, or panic recovery.
type Middleware func(handler Handler) Handler

// chainMiddlewares wraps the handler with middlewares in the order they were added.
// Middlewares are applied in reverse so that the first added runs first.
func chainMiddlewares(handler Handler, middlewares []Middleware) Handler {

	for i := len(middlewares) - 1; i >= 0; i-- {
		handler = middlewares[i](handler)
	}
	return handler
}
