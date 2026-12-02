package routing

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
)

func TestMessageRelaysAcrossThreeNodesAndSuppressesDuplicates(t *testing.T) {
	delivered := make(chan message.Message, 8)
	nodeC := startRoutedNode(t, "node-c", delivered)
	nodeB := startRoutedNode(t, "node-b", nil)
	if err := nodeB.router.AddPeer("node-c", nodeC.node.Listener.Addr().String()); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}

	client, ack, err := node.Connect(nodeB.node.Listener.Addr().String(), "node-a", "node-c", "hello-1", "hello via relay")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer client.Close()
	if ack.ID != "hello-1" {
		t.Fatalf("handshake acknowledgement ID = %q, want hello-1", ack.ID)
	}

	assertDelivered := func(wantID string, wantTTL int) {
		t.Helper()
		select {
		case got := <-delivered:
			if got.ID != wantID || got.Destination != "node-c" || got.TTL != wantTTL {
				t.Fatalf("delivered message = %+v, want ID %q TTL %d to node-c", got, wantID, wantTTL)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for message %q at node-c", wantID)
		}
	}
	assertDelivered("hello-1", 7)

	if _, err := client.Send(message.Message{ID: "message-2", TTL: 8, Payload: "second hop"}); err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	assertDelivered("message-2", 7)

	if _, err := client.Send(message.Message{ID: "message-2", TTL: 8, Payload: "duplicate"}); err != nil {
		t.Fatalf("Send() duplicate error = %v", err)
	}
	select {
	case got := <-delivered:
		t.Fatalf("duplicate was delivered to node-c: %+v", got)
	case <-time.After(100 * time.Millisecond):
	}

	if _, err := client.Send(message.Message{ID: "ttl-expired", TTL: 1, Payload: "must not relay"}); err != nil {
		t.Fatalf("Send() TTL-limited message error = %v", err)
	}
	select {
	case got := <-delivered:
		t.Fatalf("TTL-limited message was delivered to node-c: %+v", got)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestRouterRequiresRouteToForward(t *testing.T) {
	router, err := New("node-b", nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer router.Close()

	err = router.Handle("node-a", message.Message{
		Type:        node.MessageType,
		ID:          "message-1",
		Source:      "node-a",
		Destination: "node-c",
		TTL:         8,
	})
	if !errors.Is(err, ErrNoRoute) {
		t.Fatalf("Handle() error = %v, want ErrNoRoute", err)
	}
}

func TestRouterSerializesConcurrentForwardsToSamePeer(t *testing.T) {
	delivered := make(chan message.Message, 4)
	nodeC := startRoutedNode(t, "node-c", delivered)
	nodeB := startRoutedNode(t, "node-b", nil)
	if err := nodeB.router.AddPeer("node-c", nodeC.node.Listener.Addr().String()); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}

	clientA, _, err := node.Connect(nodeB.node.Listener.Addr().String(), "node-a", "node-c", "hello-a", "initial A")
	if err != nil {
		t.Fatalf("Connect(node-a) error = %v", err)
	}
	defer clientA.Close()
	clientD, _, err := node.Connect(nodeB.node.Listener.Addr().String(), "node-d", "node-c", "hello-d", "initial D")
	if err != nil {
		t.Fatalf("Connect(node-d) error = %v", err)
	}
	defer clientD.Close()

	receivedIDs := make(map[string]bool)
	for range 2 {
		select {
		case got := <-delivered:
			receivedIDs[got.ID] = true
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial relayed messages")
		}
	}
	if !receivedIDs["hello-a"] || !receivedIDs["hello-d"] {
		t.Fatalf("initial messages received = %v, want hello-a and hello-d", receivedIDs)
	}

	type sendResult struct {
		id  string
		err error
	}
	results := make(chan sendResult, 2)
	go func() {
		_, err := clientA.Send(message.Message{ID: "message-a", Payload: "from A"})
		results <- sendResult{id: "message-a", err: err}
	}()
	go func() {
		_, err := clientD.Send(message.Message{ID: "message-d", Payload: "from D"})
		results <- sendResult{id: "message-d", err: err}
	}()
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Errorf("Send(%s) error = %v", result.id, result.err)
		}
	}

	receivedIDs = make(map[string]bool)
	for range 2 {
		select {
		case got := <-delivered:
			receivedIDs[got.ID] = true
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for concurrent relayed messages")
		}
	}
	if !receivedIDs["message-a"] || !receivedIDs["message-d"] {
		t.Fatalf("concurrent messages received = %v, want message-a and message-d", receivedIDs)
	}
}

func TestRouterDeliversEmptyHandshakePayload(t *testing.T) {
	delivered := make(chan message.Message, 1)
	router, err := New("node-b", func(msg message.Message) {
		delivered <- msg
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer router.Close()

	if err := router.Handle("node-a", message.Message{
		Type:        node.HandshakeType,
		ID:          "empty-message",
		Source:      "node-a",
		Destination: "node-b",
		TTL:         8,
	}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	select {
	case got := <-delivered:
		if got.ID != "empty-message" {
			t.Fatalf("delivered ID = %q, want empty-message", got.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("router did not deliver an empty-payload handshake")
	}
}

func TestParsePeer(t *testing.T) {
	id, address, err := ParsePeer("node-c=192.168.1.30:7000")
	if err != nil {
		t.Fatalf("ParsePeer() error = %v", err)
	}
	if id != "node-c" || address != "192.168.1.30:7000" {
		t.Fatalf("ParsePeer() = %q, %q", id, address)
	}
	if _, _, err := ParsePeer("node-c=not-an-address"); err == nil {
		t.Fatal("ParsePeer() error = nil for invalid address")
	}
}

type routedNode struct {
	node   *node.Node
	router *Router
	cancel context.CancelFunc
	done   chan error
}

func startRoutedNode(t *testing.T, id string, delivered chan<- message.Message) *routedNode {
	t.Helper()
	n, err := node.Listen("127.0.0.1:0", id)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	router, err := New(id, func(msg message.Message) {
		if delivered != nil {
			delivered <- msg
		}
	})
	if err != nil {
		_ = n.Close()
		t.Fatalf("New() router error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := &routedNode{node: n, router: router, cancel: cancel, done: make(chan error, 1)}
	go func() {
		result.done <- n.ServeFrom(ctx, func(fromPeer string, msg message.Message) {
			if err := router.Handle(fromPeer, msg); err != nil {
				t.Errorf("Router.Handle(%s, %s) error = %v", fromPeer, msg.ID, err)
			}
		})
	}()
	t.Cleanup(func() {
		cancel()
		_ = router.Close()
		_ = n.Close()
		select {
		case err := <-result.done:
			if err != nil {
				t.Errorf("ServeFrom() error = %v", err)
			}
		case <-time.After(time.Second):
			t.Error("ServeFrom() did not stop during cleanup")
		}
	})
	return result
}

func TestRouterRejectsSelfPeer(t *testing.T) {
	router, err := New("node-a", nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer router.Close()
	if err := router.AddPeer("node-a", net.JoinHostPort("127.0.0.1", "7000")); err == nil {
		t.Fatal("AddPeer() accepted the router's own node ID")
	}
}
