package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"Blue-talk/internal/message"
	"Blue-talk/internal/transport"
)

const (
	HandshakeType = "hello"
	AckType       = "hello_ack"
	MessageType   = "message"
)

type Node struct {
	ID       string
	Listener net.Listener
}

func Listen(address, id string) (*Node, error) {
	return ListenWithTransport(transport.TCP{}, address, id)
}

func ListenWithTransport(network transport.Transport, address, id string) (*Node, error) {
	if network == nil {
		return nil, errors.New("transport cannot be nil")
	}
	listener, err := network.Listen(address)
	if err != nil {
		return nil, fmt.Errorf("listen on %s using %s transport: %w", address, network.Name(), err)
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

// Serve accepts peers until ctx is cancelled. Each connection is handled
// independently and remains open until its peer disconnects or ctx is cancelled.
func (n *Node) Serve(ctx context.Context, onMessage func(message.Message)) error {
	return n.ServeFrom(ctx, func(_ string, msg message.Message) error {
		if onMessage != nil {
			onMessage(msg)
		}
		return nil
	})
}

// ServeFrom accepts peers and reports both the connected peer ID and each
// message. The peer ID comes from the connection handshake, not the message
// source, which can remain the original sender when messages are relayed.
func (n *Node) ServeFrom(ctx context.Context, onMessage func(peerID string, msg message.Message) error) error {
	var connections sync.Map
	var handlers sync.WaitGroup
	done := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = n.Listener.Close()
			connections.Range(func(key, _ interface{}) bool {
				_ = key.(net.Conn).Close()
				return true
			})
		case <-done:
		}
	}()
	defer func() {
		close(done)
		_ = n.Listener.Close()
		connections.Range(func(key, _ interface{}) bool {
			_ = key.(net.Conn).Close()
			return true
		})
		handlers.Wait()
		<-watcherDone
	}()

	for {
		conn, err := n.Listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept connection: %w", err)
		}
		connections.Store(conn, struct{}{})
		handlers.Add(1)
		go func() {
			defer handlers.Done()
			defer connections.Delete(conn)
			defer conn.Close()
			servePeer(conn, n.ID, onMessage)
		}()
	}
}

func servePeer(conn net.Conn, nodeID string, onMessage func(peerID string, msg message.Message) error) {
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	decoder := json.NewDecoder(conn)
	var incoming message.Message
	if err := decoder.Decode(&incoming); err != nil || incoming.Type != HandshakeType {
		return
	}
	peerID := incoming.Source
	if onMessage != nil {
		if err := onMessage(peerID, incoming); err != nil {
			return
		}
	}
	ack := acknowledgement(nodeID, incoming)
	if message.Encode(conn, ack) != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})

	for {
		if err := decoder.Decode(&incoming); err != nil {
			return
		}
		if incoming.Type != MessageType {
			return
		}
		if onMessage != nil {
			if err := onMessage(peerID, incoming); err != nil {
				return
			}
		}
		if message.Encode(conn, acknowledgement(nodeID, incoming)) != nil {
			return
		}
	}
}

func acknowledgement(nodeID string, incoming message.Message) message.Message {
	return message.Message{
		Type:        AckType,
		ID:          incoming.ID,
		Source:      nodeID,
		Destination: incoming.Source,
		TTL:         incoming.TTL,
		Payload:     "acknowledged",
	}
}

// Peer is a persistent connection established with the existing hello handshake.
type Peer struct {
	conn        net.Conn
	decoder     *json.Decoder
	source      string
	destination string
	mu          sync.Mutex
}

// Connect opens a persistent peer connection and performs the existing handshake.
func Connect(address, source, destination, id, payload string) (*Peer, message.Message, error) {
	return ConnectWithTransport(transport.TCP{}, address, source, destination, id, payload)
}

func ConnectWithTransport(network transport.Transport, address, source, destination, id, payload string) (*Peer, message.Message, error) {
	if network == nil {
		return nil, message.Message{}, errors.New("transport cannot be nil")
	}
	conn, err := network.Dial(address, 10*time.Second)
	if err != nil {
		return nil, message.Message{}, fmt.Errorf("dial %s using %s transport: %w", address, network.Name(), err)
	}
	peer := &Peer{
		conn:        conn,
		decoder:     json.NewDecoder(conn),
		source:      source,
		destination: destination,
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	hello := message.Message{
		Type:        HandshakeType,
		ID:          id,
		Source:      source,
		Destination: destination,
		TTL:         8,
		Payload:     payload,
	}
	if err := message.Encode(conn, hello); err != nil {
		_ = conn.Close()
		return nil, message.Message{}, fmt.Errorf("encode handshake: %w", err)
	}
	ack, err := peer.readAcknowledgement(id)
	if err != nil {
		_ = conn.Close()
		return nil, ack, err
	}
	_ = conn.SetDeadline(time.Time{})
	return peer, ack, nil
}

// Send writes one message and waits for its acknowledgement.
func (p *Peer) Send(msg message.Message) (message.Message, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.conn.SetDeadline(time.Now().Add(10 * time.Second))
	defer p.conn.SetDeadline(time.Time{})

	msg.Type = MessageType
	if msg.Source == "" {
		msg.Source = p.source
	}
	if msg.Destination == "" {
		msg.Destination = p.destination
	}
	if msg.TTL == 0 {
		msg.TTL = 8
	}
	if err := message.Encode(p.conn, msg); err != nil {
		return message.Message{}, fmt.Errorf("encode message: %w", err)
	}
	return p.readAcknowledgement(msg.ID)
}

func (p *Peer) readAcknowledgement(id string) (message.Message, error) {
	var ack message.Message
	if err := p.decoder.Decode(&ack); err != nil {
		return ack, fmt.Errorf("decode acknowledgement: %w", err)
	}
	if ack.Type != AckType {
		return ack, errors.New("unexpected acknowledgement type")
	}
	if ack.ID != id {
		return ack, errors.New("acknowledgement ID does not match message ID")
	}
	return ack, nil
}

func (p *Peer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.conn.Close()
}

func Dial(address, source, destination, id, payload string) (message.Message, error) {
	return DialWithTransport(transport.TCP{}, address, source, destination, id, payload)
}

func DialWithTransport(network transport.Transport, address, source, destination, id, payload string) (message.Message, error) {
	if network == nil {
		return message.Message{}, errors.New("transport cannot be nil")
	}
	conn, err := network.Dial(address, 10*time.Second)
	if err != nil {
		return message.Message{}, fmt.Errorf("dial %s using %s transport: %w", address, network.Name(), err)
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
