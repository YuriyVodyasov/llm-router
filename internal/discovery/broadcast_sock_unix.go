//go:build unix

package discovery

import (
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

// setBroadcast enables SO_BROADCAST for subnet-directed and limited broadcast sends.
func setBroadcast(rawConn syscall.RawConn) error {
	const enable = 1

	var sockErr error

	ctrlErr := rawConn.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_BROADCAST, enable)
	})
	if ctrlErr != nil {
		return fmt.Errorf("socket control: %w", ctrlErr)
	}

	if sockErr != nil {
		return fmt.Errorf("set SO_BROADCAST: %w", sockErr)
	}

	return nil
}
