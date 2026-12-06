//go:build linux || darwin

package trevrpc

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// setTCPNotSentLowat sets TCP_NOTSENT_LOWAT, in bytes, on the socket.
func setTCPNotSentLowat(c syscall.RawConn, bytes int) error {
	var err error
	if controlErr := c.Control(func(fd uintptr) {
		err = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, bytes)
	}); controlErr != nil {
		return controlErr
	}
	return err
}
