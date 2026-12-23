package auth

import "errors"

// ErrLastRootKey is returned when attempting to revoke the last remaining root key.
var ErrLastRootKey = errors.New("cannot revoke the last root key")

// ErrKeyNotFound is returned when an API key ID does not exist in the store.
var ErrKeyNotFound = errors.New("key not found")

// ErrInvalidMaxConcurrent is returned when a key's max_concurrent limit is negative.
var ErrInvalidMaxConcurrent = errors.New("max_concurrent must not be negative")
