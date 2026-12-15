package transport

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

type Transport interface {
	Name() string
	Listen(address string) (net.Listener, error)
	Dial(address string, timeout time.Duration) (net.Conn, error)
}

type TCP struct{}

func (TCP) Name() string {
	return "tcp"
}

func (TCP) Listen(address string) (net.Listener, error) {
	return net.Listen("tcp", address)
}

func (TCP) Dial(address string, timeout time.Duration) (net.Conn, error) {
	if timeout <= 0 {
		return nil, errors.New("TCP dial timeout must be positive")
	}
	return net.DialTimeout("tcp", address, timeout)
}

func Select(name string) (Transport, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "tcp", "wifi":
		return TCP{}, nil
	default:
		return nil, fmt.Errorf("unsupported transport %q (available: tcp, wifi)", name)
	}
}
