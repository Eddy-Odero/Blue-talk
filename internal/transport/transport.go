package transport

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

type Transport interface {
	Name() string
	ValidateAddress(address string) error
	Listen(address string) (net.Listener, error)
	Dial(address string, timeout time.Duration) (net.Conn, error)
}

type TCP struct{}

func (TCP) Name() string {
	return "tcp"
}

func (TCP) ValidateAddress(address string) error {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid TCP peer address %q: %w", address, err)
	}
	if strings.TrimSpace(host) == "" {
		return fmt.Errorf("invalid TCP peer address %q: host cannot be empty", address)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid TCP peer port in %q", address)
	}
	return nil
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
	case "ble", "bluetooth":
		return BLE{}, nil
	default:
		return nil, fmt.Errorf("unsupported transport %q (available: tcp, wifi, ble)", name)
	}
}
