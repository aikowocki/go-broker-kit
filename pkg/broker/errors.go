package broker

import "errors"

// Sentinel errors returned by broker implementations.
var (
	ErrNotConnected        = errors.New("not connected")
	ErrClosed              = errors.New("closed")
	ErrFeatureNotSupported = errors.New("feature not supported")
	ErrUnknownDriver       = errors.New("unknown driver")
)
