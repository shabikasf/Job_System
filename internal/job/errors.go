package job

import(
	"errors"
)

var ErrJobNotFound = errors.New("job not found")
var ErrInvalidTransition = errors.New("invalid transition")

