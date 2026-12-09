//go:build linux

package sink

import (
	"net"
	"syscall"
	"time"
)

const tcpUserTimeout = 0x12 // TCP_USER_TIMEOUT

// control sets TCP_USER_TIMEOUT so a dead peer fails an in-flight request within
// the bound the design assumes (3.5).
func control(d time.Duration) func(network, address string, c syscall.RawConn) error {
	return func(network, address string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(d/time.Millisecond))
		}); err != nil {
			return err
		}
		return serr
	}
}

func newDialer(userTimeout time.Duration) *net.Dialer {
	return &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second, Control: control(userTimeout)}
}
