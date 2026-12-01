//go:build !windows

package discovery

import "net"

func enableMulticastLoopback(*net.UDPConn) error {
	return nil
}
