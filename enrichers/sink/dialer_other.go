//go:build !linux

package sink

import (
	"net"
	"time"
)

func newDialer(time.Duration) *net.Dialer {
	return &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
}
