package auth

import "errors"

// ErrLastRootKey is returned when attempting to revoke the last remaining root key.
var ErrLastRootKey = errors.New("cannot revoke the last root key")

// ErrKeyNotFound is returned when an API key ID does not exist in the store.
var ErrKeyNotFound = errors.New("key not found")

// ErrInvalidMaxConcurrent is returned when a key's max_concurrent limit is negative.
var ErrInvalidMaxConcurrent = errors.New("max_concurrent must not be negative")

// ErrMissingCredentials is returned when a request carries no authentication credentials.
var ErrMissingCredentials = errors.New("authentication required")

// ErrBadCredentials is returned when an Authorization header is syntactically malformed.
var ErrBadCredentials = errors.New("invalid Authorization header format")

// ErrInvalidCredentials is returned when supplied credentials do not match an active key.
var ErrInvalidCredentials = errors.New("invalid API key")

// ErrInvalidIndexPattern is returned when an index allowlist pattern is empty or malformed.
var ErrInvalidIndexPattern = errors.New("invalid index pattern")

// ErrSystemIndexWrite is returned when a write index allowlist targets the reserved system.* namespace.
var ErrSystemIndexWrite = errors.New("write_indexes may not target system.*")

// ErrInvalidRootKey is returned when a configured bootstrap root key does not match the lynx_rk_ format.
var ErrInvalidRootKey = errors.New("invalid root key format")

// ErrKeyIDConflict is returned when importing a key whose ID already exists with a different secret.
var ErrKeyIDConflict = errors.New("key id already exists with a different secret")
