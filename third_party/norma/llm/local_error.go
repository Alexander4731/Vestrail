package llm

import "errors"

// LocalRequestError means the host refused admission before sending a request.
// Retrying another endpoint cannot resolve a local budget or storage failure.
type LocalRequestError struct{ Err error }

func (e *LocalRequestError) Error() string { return e.Err.Error() }
func (e *LocalRequestError) Unwrap() error { return e.Err }

func IsLocalRequestError(err error) bool {
	var local *LocalRequestError
	return errors.As(err, &local)
}
