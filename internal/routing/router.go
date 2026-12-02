package routing

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
)

const (
	deduplicationTTL = 10 * time.Minute
	maximumSeenIDs   = 8192
	relayHandshakeID = "__relay-link-"
)

var ErrNoRoute = errors.New("no route to message destination")

type peerRoute struct {
	address string
	peer    *node.Peer
}

// Router forwards messages to the configured next hop for their destination.
// Message IDs suppress duplicates and TTL bounds routes that contain loops.
type Router struct {
	id      string
	deliver func(message.Message)

	mu       sync.Mutex
	peers    map[string]*peerRoute
	routes   map[string]string
	seen     map[string]time.Time
	sequence atomic.Uint64
	closed   bool
}

func New(id string, deliver func(message.Message)) (*Router, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("node ID cannot be empty")
	}
	return &Router{
		id:      id,
		deliver: deliver,
		peers:   make(map[string]*peerRoute),
		routes:  make(map[string]string),
		seen:    make(map[string]time.Time),
	}, nil
}

// AddPeer registers a direct neighbor. Addresses must be
// host:port pairs; the connection is opened only when a message is forwarded.
func (r *Router) AddPeer(id, address string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("peer ID cannot be empty")
	}
	if id == r.id {
		return errors.New("a node cannot add itself as a peer")
	}
	parsedID, parsedAddress, err := ParsePeer(id + "=" + address)
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errors.New("router is closed")
	}
	if existing := r.peers[parsedID]; existing != nil {
		if existing.address == parsedAddress {
			return nil
		}
		if existing.peer != nil {
			_ = existing.peer.Close()
		}
	}
	r.peers[parsedID] = &peerRoute{address: parsedAddress}
	return nil
}

// AddRoute configures the next hop to use for a destination that is not
// directly connected. The next hop must already be registered with AddPeer.
func (r *Router) AddRoute(destination, nextHop string) error {
	if strings.TrimSpace(destination) == "" {
		return errors.New("route destination cannot be empty")
	}
	if destination == r.id {
		return errors.New("a node cannot add a route to itself")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errors.New("router is closed")
	}
	if _, ok := r.peers[nextHop]; !ok {
		return fmt.Errorf("route next hop %q is not a configured peer", nextHop)
	}
	r.routes[destination] = nextHop
	return nil
}

// Handle delivers messages addressed to this node or forwards each message to
// its selected next hop. fromPeer is the connected neighbor ID, not the original
// message source, which lets the router detect routes pointing back to sender.
func (r *Router) Handle(fromPeer string, incoming message.Message) error {
	if incoming.Type != node.HandshakeType && incoming.Type != node.MessageType {
		return nil
	}
	if incoming.Type == node.HandshakeType && strings.HasPrefix(incoming.ID, relayHandshakeID) {
		return nil
	}
	if incoming.ID == "" || incoming.Source == "" || incoming.Destination == "" {
		return errors.New("message ID, source, and destination are required for routing")
	}

	if r.isDuplicate(incoming.Source, incoming.ID) {
		return nil
	}
	if incoming.Destination == r.id {
		if r.deliver != nil {
			r.deliver(incoming)
		}
		return nil
	}
	if incoming.TTL <= 1 {
		return nil
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("router is closed")
	}
	nextHop := r.routes[incoming.Destination]
	if nextHop == "" {
		if _, directlyConnected := r.peers[incoming.Destination]; directlyConnected {
			nextHop = incoming.Destination
		}
	}
	if nextHop == "" {
		r.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrNoRoute, incoming.Destination)
	}
	if nextHop == fromPeer {
		r.mu.Unlock()
		return fmt.Errorf("route to %s points back to incoming peer %s", incoming.Destination, fromPeer)
	}
	route := r.peers[nextHop]
	r.mu.Unlock()

	forwarded := incoming
	forwarded.Type = node.MessageType
	forwarded.TTL--
	peer, err := r.connection(nextHop, route)
	if err != nil {
		return fmt.Errorf("connect to next hop %s: %w", nextHop, err)
	}
	if _, err := peer.Send(forwarded); err != nil {
		r.dropConnection(nextHop, route, peer)
		return fmt.Errorf("forward through next hop %s: %w", nextHop, err)
	}
	return nil
}

func (r *Router) dropConnection(id string, route *peerRoute, peer *node.Peer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current := r.peers[id]; current == route && current.peer == peer {
		_ = current.peer.Close()
		current.peer = nil
	}
}

func (r *Router) isDuplicate(source, id string) bool {
	now := time.Now()
	key := source + "\x00" + id
	r.mu.Lock()
	defer r.mu.Unlock()

	for seenID, seenAt := range r.seen {
		if now.Sub(seenAt) > deduplicationTTL {
			delete(r.seen, seenID)
		}
	}
	if _, exists := r.seen[key]; exists {
		return true
	}
	if len(r.seen) >= maximumSeenIDs {
		var oldestKey string
		var oldestTime time.Time
		for seenID, seenAt := range r.seen {
			if oldestKey == "" || seenAt.Before(oldestTime) {
				oldestKey, oldestTime = seenID, seenAt
			}
		}
		delete(r.seen, oldestKey)
	}
	r.seen[key] = now
	return false
}

func (r *Router) connection(id string, route *peerRoute) (*node.Peer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("router is closed")
	}
	current := r.peers[id]
	if current == nil || current != route {
		return nil, errors.New("peer route changed")
	}
	if current.peer != nil {
		return current.peer, nil
	}

	handshakeID := fmt.Sprintf("%s%s-%d", relayHandshakeID, r.id, r.sequence.Add(1))
	peer, _, err := node.Connect(current.address, r.id, id, handshakeID, "")
	if err != nil {
		return nil, err
	}
	current.peer = peer
	return peer, nil
}

func (r *Router) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var closeErrors []error
	for _, route := range r.peers {
		if route.peer != nil {
			if err := route.peer.Close(); err != nil {
				closeErrors = append(closeErrors, err)
			}
		}
	}
	return errors.Join(closeErrors...)
}

func ParsePeer(value string) (id, address string, err error) {
	id, address, ok := strings.Cut(value, "=")
	if !ok {
		return "", "", fmt.Errorf("peer must use id=host:port format")
	}
	if strings.TrimSpace(id) == "" {
		return "", "", errors.New("peer ID cannot be empty")
	}
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", fmt.Errorf("invalid peer address %q: %w", address, err)
	}
	if strings.TrimSpace(host) == "" {
		return "", "", fmt.Errorf("invalid peer address %q: host cannot be empty", address)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return "", "", fmt.Errorf("invalid peer port in %q", address)
	}
	return id, address, nil
}

func ParseRoute(value string) (destination, nextHop string, err error) {
	destination, nextHop, ok := strings.Cut(value, "=")
	if !ok {
		return "", "", errors.New("route must use destination=next-hop format")
	}
	if strings.TrimSpace(destination) == "" || strings.TrimSpace(nextHop) == "" {
		return "", "", errors.New("route destination and next hop cannot be empty")
	}
	return destination, nextHop, nil
}
