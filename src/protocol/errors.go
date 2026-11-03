package protocol

import (
	"errors"
	"fmt"
)

// ErrMalformed means the bytes do not follow the wire format; the receiver drops them or closes the session.
var ErrMalformed = errors.New("protocol: malformed message")

// malformed wraps ErrMalformed with a reason, so errors.Is still matches it.
func malformed(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMalformed, fmt.Sprintf(format, args...))
}
