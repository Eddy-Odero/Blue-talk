package node

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"Blue-talk/internal/message"
	"Blue-talk/internal/transport"
)

func TestTCPHandshake(t *testing.T) {
	n, err := Listen("127.0.0.1:0", "node-a")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer n.Close()

	type acceptResult struct {
		incomingID string
		err        error
	}
	result := make(chan acceptResult, 1)
	go func() {
		incoming, _, err := n.AcceptOne()
		if err != nil {
			result <- acceptResult{err: err}
			return
		}
		result <- acceptResult{incomingID: incoming.ID}
	}()

	ack, err := Dial(n.Listener.Addr().String(), "node-b", "node-a", "hello-1", "Hello!")
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	if ack.Type != AckType || ack.ID != "hello-1" {
		t.Fatalf("acknowledgement = %+v, want hello_ack for hello-1", ack)
	}
	accepted := <-result
	if accepted.err != nil {
		t.Fatalf("AcceptOne() error = %v", accepted.err)
	}
	if accepted.incomingID != "hello-1" {
		t.Fatalf("incoming message ID = %q, want hello-1", accepted.incomingID)
	}
}

func TestWiFiTransportExchangesMessageOverIP(t *testing.T) {
	network, err := transport.Select("wifi")
	if err != nil {
		t.Fatalf("Select(wifi) error = %v", err)
	}
	n, err := ListenWithTransport(network, "127.0.0.1:0", "node-a")
	if err != nil {
		t.Fatalf("ListenWithTransport() error = %v", err)
	}
	defer n.Close()

	received := make(chan message.Message, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- n.Serve(ctx, func(msg message.Message) {
			received <- msg
		})
	}()
	defer func() {
		cancel()
		_ = n.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve() error = %v", err)
			}
		case <-time.After(time.Second):
			t.Error("Serve() did not stop")
		}
	}()

	peer, _, err := ConnectWithTransport(network, n.Listener.Addr().String(), "node-b", "node-a", "wifi-hello", "wifi over TCP")
	if err != nil {
		t.Fatalf("ConnectWithTransport() error = %v", err)
	}
	defer peer.Close()
	select {
	case got := <-received:
		if got.ID != "wifi-hello" || got.Payload != "wifi over TCP" {
			t.Fatalf("received message = %+v, want wifi-hello over TCP", got)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive Wi-Fi IP transport message")
	}
}

func TestPersistentConnectionExchangesMultipleMessages(t *testing.T) {
	n, received, _, _, _ := startServingNode(t, 3)
	peer, ack, err := Connect(n.Listener.Addr().String(), "node-b", "node-a", "hello-1", "Hello!")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer peer.Close()
	if ack.ID != "hello-1" {
		t.Fatalf("handshake acknowledgement ID = %q, want hello-1", ack.ID)
	}

	for _, id := range []string{"message-1", "message-2"} {
		ack, err := peer.Send(message.Message{ID: id, Payload: "still here"})
		if err != nil {
			t.Fatalf("Send(%q) error = %v", id, err)
		}
		if ack.ID != id {
			t.Fatalf("acknowledgement ID = %q, want %q", ack.ID, id)
		}
	}

	for _, want := range []string{"hello-1", "message-1", "message-2"} {
		select {
		case got := <-received:
			if got.ID != want {
				t.Fatalf("received ID = %q, want %q", got.ID, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %q", want)
		}
	}
}

func TestServeHandlesConcurrentPeersAndDisconnects(t *testing.T) {
	const peers = 4
	n, received, _, _, _ := startServingNode(t, peers*2+2)
	var peersOpened []*Peer
	for i := 0; i < peers; i++ {
		peer, _, err := Connect(n.Listener.Addr().String(), "node-b", "node-a", fmt.Sprintf("hello-%d", i), "hello")
		if err != nil {
			t.Fatalf("Connect() %d error = %v", i, err)
		}
		peersOpened = append(peersOpened, peer)
		if _, err := peer.Send(message.Message{ID: fmt.Sprintf("message-%d", i), Payload: "concurrent"}); err != nil {
			t.Fatalf("Send() %d error = %v", i, err)
		}
	}
	for _, peer := range peersOpened {
		if err := peer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}
	reconnected, _, err := Connect(n.Listener.Addr().String(), "node-c", "node-a", "hello-after-disconnect", "reconnected")
	if err != nil {
		t.Fatalf("Connect() after peer disconnects error = %v", err)
	}
	if _, err := reconnected.Send(message.Message{ID: "message-after-disconnect", Payload: "still listening"}); err != nil {
		t.Fatalf("Send() after peer disconnects error = %v", err)
	}
	_ = reconnected.Close()
	for i := 0; i < peers*2+2; i++ {
		select {
		case <-received:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for concurrent peer messages")
		}
	}
}

func TestServeCancellationClosesIdlePeersAndListener(t *testing.T) {
	n, _, cancel, done, serveErr := startServingNode(t, 1)
	peer, _, err := Connect(n.Listener.Addr().String(), "node-b", "node-a", "hello-1", "hello")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	cancel()
	select {
	case <-done:
		if err := <-serveErr; err != nil {
			t.Fatalf("Serve() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after cancellation")
	}
	_ = peer.Close()
	if conn, err := net.DialTimeout("tcp", n.Listener.Addr().String(), 50*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("listener accepted a connection after Serve stopped")
	}
}

func startServingNode(t *testing.T, buffer int) (*Node, <-chan message.Message, context.CancelFunc, <-chan struct{}, <-chan error) {
	t.Helper()
	n, err := Listen("127.0.0.1:0", "node-a")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	received := make(chan message.Message, buffer)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	serveErr := make(chan error, 1)
	t.Cleanup(func() {
		cancel()
		_ = n.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("Serve() did not stop during cleanup")
		}
	})
	go func() {
		serveErr <- n.Serve(ctx, func(msg message.Message) { received <- msg })
		close(done)
	}()
	return n, received, cancel, done, serveErr
}
