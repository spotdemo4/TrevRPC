//go:build !linux

package trevrpc

import "syscall"

// newTCPConnStats returns nil: only Linux exposes the TCP_INFO the stats of a
// TCP connection come from.
func newTCPConnStats(syscall.RawConn) connectionStatsSource { return nil }
