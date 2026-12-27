//go:build windows

package discovery

import (
	"fmt"
	"syscall"
)

// setBroadcast enables SO_BROADCAST on the socket so it may send to
// subnet-directed and limited broadcast addresses.
func setBroadcast(rawConn syscall.RawConn) error {
	const enable = 1

	var sockErr error

	ctrlErr := rawConn.Control(func(fd uintptr) {
		sockErr = syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, enable)
	})
	if ctrlErr != nil {
		return fmt.Errorf("socket control: %w", ctrlErr)
	}

	if sockErr != nil {
		return fmt.Errorf("set SO_BROADCAST: %w", sockErr)
	}

	return nil
}
