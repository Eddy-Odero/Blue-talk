package node

import (
	"errors"
	"fmt"
	"net"
	"time"

	"Blue-talk/internal/message"
)

const (
	HandshakeType = "hello"
	AckType       = "hello_ack"
)

type Node struct {
	ID       string
	Listener net.Listener
}

func Listen(address, id string) (*Node, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", address, err)
	}

	return &Node{ID: id, Listener: listener}, nil
}

func (n *Node) Close() error {
	return n.Listener.Close()
}

func (n *Node) AcceptOne() (message.Message, message.Message, error) {
	conn, err := n.Listener.Accept()
	if err != nil {
		return message.Message{}, message.Message{}, fmt.Errorf("accept connection: %w", err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	incoming, err := message.Decode(conn)
	if err != nil {
		return message.Message{}, message.Message{}, fmt.Errorf("decode incoming message: %w", err)
	}
	if incoming.Type != HandshakeType {
		return incoming, message.Message{}, fmt.Errorf("unexpected message type %q", incoming.Type)
	}

	ack := message.Message{
		Type:        AckType,
		ID:          incoming.ID,
		Source:      n.ID,
		Destination: incoming.Source,
		TTL:         incoming.TTL,
		Payload:     "acknowledged",
	}
	if err := message.Encode(conn, ack); err != nil {
		return incoming, message.Message{}, fmt.Errorf("encode acknowledgement: %w", err)
	}

	return incoming, ack, nil
}

func Dial(address, source, destination, id, payload string) (message.Message, error) {
	conn, err := net.DialTimeout("tcp", address, 10*time.Second)
	if err != nil {
		return message.Message{}, fmt.Errorf("dial %s: %w", address, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	outgoing := message.Message{
		Type:        HandshakeType,
		ID:          id,
		Source:      source,
		Destination: destination,
		TTL:         8,
		Payload:     payload,
	}
	if err := message.Encode(conn, outgoing); err != nil {
		return message.Message{}, fmt.Errorf("encode handshake: %w", err)
	}

	ack, err := message.Decode(conn)
	if err != nil {
		return message.Message{}, fmt.Errorf("decode acknowledgement: %w", err)
	}
	if ack.Type != AckType {
		return ack, errors.New("unexpected acknowledgement type")
	}
	if ack.ID != outgoing.ID {
		return ack, errors.New("acknowledgement ID does not match handshake ID")
	}

	return ack, nil
}
