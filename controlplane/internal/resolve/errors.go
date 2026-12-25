package resolve

import "errors"

var (
	// ErrNotFound indicates the requested incident, review item, or row was not found.
	ErrNotFound = errors.New("not found")
	// ErrNotContained indicates resolve was requested before containment completed.
	ErrNotContained = errors.New("incident is not contained yet")
	// ErrInvalidInput indicates malformed request parameters.
	ErrInvalidInput = errors.New("invalid input")
	// ErrInvalidChoice indicates a review choice cannot be applied (e.g. restore_base on RETENTION_EXPIRED).
	ErrInvalidChoice = errors.New("invalid review choice")
	// ErrConflict indicates a state conflict (e.g. review already resolved with a different choice).
	ErrConflict = errors.New("conflict")
)
