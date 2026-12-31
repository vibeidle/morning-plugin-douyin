package store

import "errors"

var (
	// ErrAccountMismatch indicates an attempt to bind a different Douyin UID to an already-bound store.
	ErrAccountMismatch = errors.New("store: account mismatch")
	// ErrInvalidArgument indicates malformed query parameters, cursors, or filter hashes.
	ErrInvalidArgument = errors.New("store: invalid argument")
	// ErrNotFound indicates the requested entity does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrCoverageIncomplete indicates the requested time window extends before oldest_covered_time_ms while history is not exhausted.
	ErrCoverageIncomplete = errors.New("store: coverage incomplete")
	// ErrSchemaTooNew is returned when opening a database whose PRAGMA user_version exceeds CurrentSchemaVersion.
	ErrSchemaTooNew = errors.New("store: database schema version is newer than supported")
)
