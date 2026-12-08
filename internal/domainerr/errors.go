package domainerr

import "errors"

var (
	ErrInvalid     = errors.New("invalid request")
	ErrNotFound    = errors.New("resource not found")
	ErrConflict    = errors.New("conflict")
	ErrForbidden   = errors.New("project access denied")
	ErrUnavailable = errors.New("temporarily unavailable")
)
