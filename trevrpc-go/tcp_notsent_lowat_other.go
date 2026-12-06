//go:build !linux && !darwin

package trevrpc

import "syscall"

// setTCPNotSentLowat does nothing: TCP_NOTSENT_LOWAT is a Linux and Darwin socket option.
func setTCPNotSentLowat(syscall.RawConn, int) error { return nil }
