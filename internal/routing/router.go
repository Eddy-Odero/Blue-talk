package routing

import (
	"context"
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
	"Blue-talk/internal/storage"
	"Blue-talk/internal/transport"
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
	deliver func(message.Message) error

	mu        sync.Mutex
	peers     map[string]*peerRoute
	routes    map[string]string
	seen      map[string]time.Time
	queue     *storage.Queue
	transport transport.Transport
	flushMu   sync.Mutex
	sequence  atomic.Uint64
	closed    bool
}

func New(id string, deliver func(message.Message)) (*Router, error) {
	return NewWithQueue(id, nil, deliver)
}

func NewWithQueue(id string, queue *storage.Queue, deliver func(message.Message)) (*Router, error) {
	var handler func(message.Message) error
	if deliver != nil {
		handler = func(msg message.Message) error {
			deliver(msg)
			return nil
		}
	}
	return NewWithQueueAndHandler(id, queue, handler)
}

func NewWithQueueAndHandler(id string, queue *storage.Queue, deliver func(message.Message) error) (*Router, error) {
	return NewWithTransportAndQueueAndHandler(id, transport.TCP{}, queue, deliver)
}

func NewWithTransportAndQueueAndHandler(id string, network transport.Transport, queue *storage.Queue, deliver func(message.Message) error) (*Router, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("node ID cannot be empty")
	}
	if network == nil {
		return nil, errors.New("transport cannot be nil")
	}
	router := &Router{
		id:        id,
		deliver:   deliver,
		peers:     make(map[string]*peerRoute),
		routes:    make(map[string]string),
		seen:      make(map[string]time.Time),
		queue:     queue,
		transport: network,
	}
	if queue != nil {
		now := time.Now()
		for _, pending := range queue.Pending() {
			router.seen[pending.Source+"\x00"+pending.ID] = now
		}
	}
	return router, nil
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
	if err := r.handleMessage(fromPeer, incoming); err != nil {
		r.forgetDuplicate(incoming.Source, incoming.ID)
		return err
	}
	return nil
}

func (r *Router) handleMessage(fromPeer string, incoming message.Message) error {
	if incoming.Destination == r.id {
		if r.deliver != nil {
			if err := r.deliver(incoming); err != nil {
				return fmt.Errorf("deliver message %s: %w", incoming.ID, err)
			}
		}
		return nil
	}
	if incoming.TTL <= 1 {
		return nil
	}

	nextHop, route, err := r.routeFor(incoming.Destination, fromPeer)
	if err != nil {
		return err
	}

	forwarded := incoming
	forwarded.Type = node.MessageType
	forwarded.TTL--
	peer, err := r.connection(nextHop, route)
	if err != nil {
		return r.enqueue(forwarded, fmt.Errorf("connect to next hop %s: %w", nextHop, err))
	}
	if _, err := peer.Send(forwarded); err != nil {
		r.dropConnection(nextHop, route, peer)
		return r.enqueue(forwarded, fmt.Errorf("forward through next hop %s: %w", nextHop, err))
	}
	return nil
}

func (r *Router) enqueue(msg message.Message, deliveryErr error) error {
	if r.queue == nil {
		return deliveryErr
	}
	if err := r.queue.Enqueue(msg); err != nil {
		return errors.Join(deliveryErr, fmt.Errorf("store message %s for later delivery: %w", msg.ID, err))
	}
	return nil
}

func (r *Router) forgetDuplicate(source, id string) {
	r.mu.Lock()
	delete(r.seen, source+"\x00"+id)
	r.mu.Unlock()
}

// Pending returns a snapshot of messages waiting for a route or an available
// next hop. A nil queue means this router has no persistent queue configured.
func (r *Router) Pending() []message.Message {
	if r.queue == nil {
		return nil
	}
	return r.queue.Pending()
}

// Flush retries queued messages without decrementing their TTL again.
func (r *Router) Flush(ctx context.Context) error {
	if r.queue == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("flush context cannot be nil")
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	var failures []error
	for _, pending := range r.queue.Pending() {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures...)
		}
		nextHop, route, err := r.routeFor(pending.Destination, "")
		if err != nil {
			failures = append(failures, fmt.Errorf("route queued message %s: %w", pending.ID, err))
			continue
		}
		peer, err := r.connection(nextHop, route)
		if err != nil {
			failures = append(failures, fmt.Errorf("connect to next hop %s for queued message %s: %w", nextHop, pending.ID, err))
			continue
		}
		if _, err := peer.Send(pending); err != nil {
			r.dropConnection(nextHop, route, peer)
			failures = append(failures, fmt.Errorf("forward queued message %s through %s: %w", pending.ID, nextHop, err))
			continue
		}
		if err := r.queue.Remove(pending.Source, pending.ID); err != nil {
			failures = append(failures, fmt.Errorf("remove delivered message %s from queue: %w", pending.ID, err))
		}
	}
	return errors.Join(failures...)
}

// Run retries pending messages immediately and then at interval until ctx is
// cancelled. Retry failures are reported through onError and retried later.
func (r *Router) Run(ctx context.Context, interval time.Duration, onError func(error)) error {
	if ctx == nil {
		return errors.New("retry context cannot be nil")
	}
	if interval <= 0 {
		return errors.New("retry interval must be positive")
	}
	if err := r.Flush(ctx); err != nil && onError != nil {
		onError(err)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.Flush(ctx); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}

func (r *Router) routeFor(destination, fromPeer string) (string, *peerRoute, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", nil, errors.New("router is closed")
	}
	nextHop := r.routes[destination]
	if nextHop == "" {
		if _, directlyConnected := r.peers[destination]; directlyConnected {
			nextHop = destination
		}
	}
	if nextHop == "" {
		return "", nil, fmt.Errorf("%w: %s", ErrNoRoute, destination)
	}
	if nextHop == fromPeer {
		return "", nil, fmt.Errorf("route to %s points back to incoming peer %s", destination, fromPeer)
	}
	return nextHop, r.peers[nextHop], nil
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
	peer, _, err := node.ConnectWithTransport(r.transport, current.address, r.id, id, handshakeID, "")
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
