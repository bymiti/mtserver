//go:build !linux

package runtime

import (
	"context"
	"errors"
)

// socketOwner is not available here: a game process an earlier core left
// running cannot be found through its socket.
func socketOwner(context.Context, string) (int, error) {
	return 0, errors.ErrUnsupported
}
