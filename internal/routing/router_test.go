package routing

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"Blue-talk/internal/e2e"
	"Blue-talk/internal/filetransfer"
	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
	"Blue-talk/internal/storage"
	"Blue-talk/internal/transport"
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

func TestChunkedFileTransferRelaysAndReassemblesAtDestination(t *testing.T) {
	sourcePath := filepath.Join(t.TempDir(), "multi-chunk.bin")
	want := make([]byte, filetransfer.ChunkSize+257)
	for index := range want {
		want[index] = byte(index % 251)
	}
	if err := os.WriteFile(sourcePath, want, 0600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	receivedDir := filepath.Join(t.TempDir(), "received")
	receiver, err := filetransfer.NewReceiver(receivedDir)
	if err != nil {
		t.Fatalf("NewReceiver() error = %v", err)
	}
	privatePEM, publicPEM, err := e2e.GenerateKeys()
	if err != nil {
		t.Fatalf("GenerateKeys() error = %v", err)
	}
	privateKey, err := e2e.LoadPrivateKey(privatePEM)
	if err != nil {
		t.Fatalf("LoadPrivateKey() error = %v", err)
	}
	publicKey, err := e2e.LoadPublicKey(publicPEM)
	if err != nil {
		t.Fatalf("LoadPublicKey() error = %v", err)
	}
	t.Cleanup(func() {
		if err := receiver.Close(); err != nil {
			t.Errorf("Receiver.Close() error = %v", err)
		}
	})
	saved := make(chan string, 1)
	receivedText := make(chan string, 1)
	nodeC, err := node.Listen("127.0.0.1:0", "node-c")
	if err != nil {
		t.Fatalf("Listen(node-c) error = %v", err)
	}
	routerC, err := NewWithQueueAndHandler("node-c", nil, func(msg message.Message) error {
		if !e2e.IsEncrypted(msg.Payload) {
			return errors.New("destination received an unencrypted test payload")
		}
		plaintext, err := e2e.Decrypt(privateKey, msg.Payload, e2e.Context{
			ID: msg.ID, Source: msg.Source, Destination: msg.Destination,
		})
		if err != nil {
			return err
		}
		msg.Payload = plaintext
		handled, path, err := receiver.Handle(msg)
		if err != nil {
			return err
		}
		if handled && path != "" {
			saved <- path
		} else if !handled {
			receivedText <- msg.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewWithQueueAndHandler() error = %v", err)
	}
	ctxC, cancelC := context.WithCancel(context.Background())
	doneC := make(chan error, 1)
	go func() {
		doneC <- nodeC.ServeFrom(ctxC, func(fromPeer string, msg message.Message) error {
			return routerC.Handle(fromPeer, msg)
		})
	}()
	t.Cleanup(func() {
		cancelC()
		_ = routerC.Close()
		_ = nodeC.Close()
		select {
		case <-doneC:
		case <-time.After(time.Second):
			t.Error("node-c server did not stop")
		}
	})

	nodeB := startRoutedNode(t, "node-b", nil)
	if err := nodeB.router.AddPeer("node-c", nodeC.Listener.Addr().String()); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}
	sender, err := filetransfer.NewSender(sourcePath, "node-a", "node-c")
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	defer sender.Close()
	first, ok, err := sender.Next()
	if err != nil || !ok {
		t.Fatalf("Next() first chunk = %v, %v; want a chunk", ok, err)
	}
	first.Payload, err = e2e.Encrypt(publicKey, first.Payload, e2e.Context{
		ID: first.ID, Source: first.Source, Destination: first.Destination,
	})
	if err != nil {
		t.Fatalf("Encrypt(first chunk) error = %v", err)
	}
	peer, _, err := node.Connect(nodeB.node.Listener.Addr().String(), first.Source, first.Destination, first.ID, first.Payload)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer peer.Close()

	for {
		part, ok, err := sender.Next()
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		if !ok {
			break
		}
		part.Payload, err = e2e.Encrypt(publicKey, part.Payload, e2e.Context{
			ID: part.ID, Source: part.Source, Destination: part.Destination,
		})
		if err != nil {
			t.Fatalf("Encrypt(chunk %s) error = %v", part.ID, err)
		}
		if _, err := peer.Send(part); err != nil {
			t.Fatalf("Send(%s) error = %v", part.ID, err)
		}
	}
	select {
	case path := <-saved:
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", path, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reassembled file length = %d, want %d", len(got), len(want))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("destination did not complete the relayed file transfer")
	}

	textID := "encrypted-text"
	encryptedText, err := e2e.Encrypt(publicKey, "private message", e2e.Context{
		ID: textID, Source: "node-a", Destination: "node-c",
	})
	if err != nil {
		t.Fatalf("Encrypt(text) error = %v", err)
	}
	if bytes.Contains([]byte(encryptedText), []byte("private message")) {
		t.Fatal("encrypted text payload contains the plaintext")
	}
	if _, err := peer.Send(message.Message{ID: textID, Payload: encryptedText}); err != nil {
		t.Fatalf("Send(encrypted text) error = %v", err)
	}
	select {
	case got := <-receivedText:
		if got != "private message" {
			t.Fatalf("decrypted text = %q, want private message", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("destination did not receive the decrypted text")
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

func TestOfflineMessagePersistsAndForwardsWhenPeerReturns(t *testing.T) {
	queuePath := filepath.Join(t.TempDir(), "offline-queue.json")
	queue, err := storage.OpenQueue(queuePath)
	if err != nil {
		t.Fatalf("OpenQueue() error = %v", err)
	}
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve peer address: %v", err)
	}
	address := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatalf("release reserved peer address: %v", err)
	}

	router, err := NewWithQueue("node-b", queue, nil)
	if err != nil {
		t.Fatalf("NewWithQueue() error = %v", err)
	}
	if err := router.AddPeer("node-c", address); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}
	incoming := message.Message{
		Type:        node.MessageType,
		ID:          "offline-message",
		Source:      "node-a",
		Destination: "node-c",
		TTL:         8,
		Payload:     "deliver after reconnect",
	}
	if err := router.Handle("node-a", incoming); err != nil {
		t.Fatalf("Handle() offline message error = %v", err)
	}
	if err := router.Handle("node-a", incoming); err != nil {
		t.Fatalf("Handle() duplicate offline message error = %v", err)
	}
	pending := router.Pending()
	if len(pending) != 1 || pending[0].ID != incoming.ID || pending[0].TTL != 7 {
		t.Fatalf("Pending() = %+v, want the message queued with TTL 7", pending)
	}
	if err := router.Close(); err != nil {
		t.Fatalf("Close() first router error = %v", err)
	}

	reopenedQueue, err := storage.OpenQueue(queuePath)
	if err != nil {
		t.Fatalf("OpenQueue(reopen) error = %v", err)
	}
	if got := reopenedQueue.Pending(); len(got) != 1 || got[0].ID != incoming.ID {
		t.Fatalf("persisted queue = %+v, want offline message", got)
	}

	delivered := make(chan message.Message, 2)
	restartedRouter, err := NewWithQueue("node-b", reopenedQueue, nil)
	if err != nil {
		t.Fatalf("NewWithQueue(restarted) error = %v", err)
	}
	if err := restartedRouter.AddPeer("node-c", address); err != nil {
		t.Fatalf("AddPeer(restarted) error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	retryDone := make(chan error, 1)
	go func() {
		retryDone <- restartedRouter.Run(ctx, 20*time.Millisecond, nil)
	}()
	destination := startRoutedNodeAt(t, "node-c", address, delivered)
	select {
	case got := <-destination.delivered:
		if got.ID != incoming.ID || got.TTL != 7 || got.Source != "node-a" {
			t.Fatalf("re-delivered message = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("destination did not receive queued message")
	}
	cancel()
	if err := <-retryDone; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if err := restartedRouter.Close(); err != nil {
		t.Fatalf("Close() restarted router error = %v", err)
	}
	if got := reopenedQueue.Pending(); len(got) != 0 {
		t.Fatalf("queue after successful delivery = %+v, want empty", got)
	}
}

func TestRouterForwardsThroughSelectedWiFiTransport(t *testing.T) {
	network, err := transport.Select("wifi")
	if err != nil {
		t.Fatalf("Select(wifi) error = %v", err)
	}
	destination, err := node.ListenWithTransport(network, "127.0.0.1:0", "node-c")
	if err != nil {
		t.Fatalf("ListenWithTransport() error = %v", err)
	}
	delivered := make(chan message.Message, 1)
	destinationRouter, err := NewWithTransportAndQueueAndHandler("node-c", network, nil, func(msg message.Message) error {
		delivered <- msg
		return nil
	})
	if err != nil {
		t.Fatalf("NewWithTransportAndQueueAndHandler(destination) error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- destination.ServeFrom(ctx, func(fromPeer string, msg message.Message) error {
			return destinationRouter.Handle(fromPeer, msg)
		})
	}()
	defer func() {
		cancel()
		_ = destinationRouter.Close()
		_ = destination.Close()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("ServeFrom() error = %v", err)
			}
		case <-time.After(time.Second):
			t.Error("destination server did not stop")
		}
	}()

	relayNode, err := node.ListenWithTransport(network, "127.0.0.1:0", "node-b")
	if err != nil {
		t.Fatalf("ListenWithTransport(relay) error = %v", err)
	}
	relay, err := NewWithTransportAndQueueAndHandler("node-b", network, nil, nil)
	if err != nil {
		t.Fatalf("NewWithTransportAndQueueAndHandler(relay) error = %v", err)
	}
	relayCtx, relayCancel := context.WithCancel(context.Background())
	relayDone := make(chan error, 1)
	go func() {
		relayDone <- relayNode.ServeFrom(relayCtx, func(fromPeer string, msg message.Message) error {
			return relay.Handle(fromPeer, msg)
		})
	}()
	defer func() {
		relayCancel()
		_ = relay.Close()
		_ = relayNode.Close()
		select {
		case err := <-relayDone:
			if err != nil {
				t.Errorf("relay ServeFrom() error = %v", err)
			}
		case <-time.After(time.Second):
			t.Error("relay server did not stop")
		}
	}()
	if err := relay.AddPeer("node-c", destination.Listener.Addr().String()); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}
	client, _, err := node.ConnectWithTransport(network, relayNode.Listener.Addr().String(), "node-a", "node-c", "wifi-test", "test Wi-Fi path")
	if err != nil {
		t.Fatalf("ConnectWithTransport() error = %v", err)
	}
	defer client.Close()
	select {
	case got := <-delivered:
		if got.ID != "wifi-test" || got.TTL != 7 {
			t.Fatalf("forwarded message = %+v, want wifi-test with TTL 7", got)
		}
	case <-time.After(time.Second):
		t.Fatal("router did not forward through the selected Wi-Fi transport")
	}
}

func TestAddRouteRequiresConfiguredNextHop(t *testing.T) {
	router, err := New("node-b", nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer router.Close()

	if err := router.AddRoute("node-c", "node-d"); err == nil {
		t.Fatal("AddRoute() succeeded for an unconfigured next hop")
	}
	if err := router.AddPeer("node-d", "127.0.0.1:7000"); err != nil {
		t.Fatalf("AddPeer() error = %v", err)
	}
	if err := router.AddRoute("node-c", "node-d"); err != nil {
		t.Fatalf("AddRoute() with configured next hop error = %v", err)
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

func TestRouterUsesConfiguredNextHopInsteadOfOtherPeers(t *testing.T) {
	delivered := make(chan message.Message, 1)
	nodeC := startRoutedNode(t, "node-c", delivered)
	nodeD := startRoutedNode(t, "node-d", nil)
	if err := nodeD.router.AddPeer("node-c", nodeC.node.Listener.Addr().String()); err != nil {
		t.Fatalf("node-d AddPeer() error = %v", err)
	}

	nodeX, observedAtX := startObservingNode(t, "node-x")
	nodeB := startRoutedNode(t, "node-b", nil)
	if err := nodeB.router.AddPeer("node-d", nodeD.node.Listener.Addr().String()); err != nil {
		t.Fatalf("node-b AddPeer(node-d) error = %v", err)
	}
	if err := nodeB.router.AddPeer("node-x", nodeX.Listener.Addr().String()); err != nil {
		t.Fatalf("node-b AddPeer(node-x) error = %v", err)
	}
	if err := nodeB.router.AddRoute("node-c", "node-d"); err != nil {
		t.Fatalf("node-b AddRoute() error = %v", err)
	}

	client, _, err := node.Connect(nodeB.node.Listener.Addr().String(), "node-a", "node-c", "routed-message", "take the configured path")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer client.Close()

	select {
	case got := <-delivered:
		if got.ID != "routed-message" || got.TTL != 6 {
			t.Fatalf("message at node-c = %+v, want TTL 6 after two relays", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("configured route did not deliver message to node-c")
	}
	select {
	case got := <-observedAtX:
		t.Fatalf("unselected peer node-x received message: %+v", got)
	case <-time.After(100 * time.Millisecond):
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

func TestFailedDestinationHandlerCanRetrySameMessage(t *testing.T) {
	calls := 0
	router, err := NewWithQueueAndHandler("node-b", nil, func(message.Message) error {
		calls++
		if calls == 1 {
			return errors.New("temporary decrypt failure")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewWithQueueAndHandler() error = %v", err)
	}
	defer router.Close()
	incoming := message.Message{
		Type:        node.MessageType,
		ID:          "encrypted-message",
		Source:      "node-a",
		Destination: "node-b",
		TTL:         8,
	}
	if err := router.Handle("node-a", incoming); err == nil {
		t.Fatal("Handle() error = nil for a failed destination handler")
	}
	if err := router.Handle("node-a", incoming); err != nil {
		t.Fatalf("Handle() retry error = %v", err)
	}
	if calls != 2 {
		t.Fatalf("destination handler calls = %d, want 2 after retry", calls)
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

func TestParsePeerWithBLETransport(t *testing.T) {
	id, address, err := ParsePeerWithTransport("node-b=11:22:33:AA:BB:CC", transport.BLE{})
	if err != nil {
		t.Fatalf("ParsePeerWithTransport() error = %v", err)
	}
	if id != "node-b" || address != "11:22:33:AA:BB:CC" {
		t.Fatalf("ParsePeerWithTransport() = %q, %q", id, address)
	}
	if _, _, err := ParsePeerWithTransport("node-b=not-a-mac", transport.BLE{}); err == nil {
		t.Fatal("ParsePeerWithTransport() accepted an invalid BLE address")
	}
}

func TestParseRoute(t *testing.T) {
	destination, nextHop, err := ParseRoute("node-c=node-d")
	if err != nil {
		t.Fatalf("ParseRoute() error = %v", err)
	}
	if destination != "node-c" || nextHop != "node-d" {
		t.Fatalf("ParseRoute() = %q, %q", destination, nextHop)
	}
	if _, _, err := ParseRoute("node-c="); err == nil {
		t.Fatal("ParseRoute() error = nil for empty next hop")
	}
}

type routedNode struct {
	node      *node.Node
	router    *Router
	cancel    context.CancelFunc
	done      chan error
	delivered <-chan message.Message
}

func startRoutedNode(t *testing.T, id string, delivered chan message.Message) *routedNode {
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
	result := &routedNode{node: n, router: router, cancel: cancel, done: make(chan error, 1), delivered: delivered}
	go func() {
		result.done <- n.ServeFrom(ctx, func(fromPeer string, msg message.Message) error {
			return router.Handle(fromPeer, msg)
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

func startRoutedNodeAt(t *testing.T, id, address string, delivered chan message.Message) *routedNode {
	t.Helper()
	n, err := node.Listen(address, id)
	if err != nil {
		t.Fatalf("Listen(%s) error = %v", address, err)
	}
	router, err := New(id, func(msg message.Message) {
		delivered <- msg
	})
	if err != nil {
		_ = n.Close()
		t.Fatalf("New() router error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := &routedNode{
		node: n, router: router, cancel: cancel, done: make(chan error, 1), delivered: delivered,
	}
	go func() {
		result.done <- n.ServeFrom(ctx, func(fromPeer string, msg message.Message) error {
			return router.Handle(fromPeer, msg)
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

func startObservingNode(t *testing.T, id string) (*node.Node, <-chan message.Message) {
	t.Helper()
	n, err := node.Listen("127.0.0.1:0", id)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	observed := make(chan message.Message, 4)
	done := make(chan error, 1)
	go func() {
		done <- n.ServeFrom(ctx, func(_ string, msg message.Message) error {
			if msg.Type == node.MessageType {
				observed <- msg
			}
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		_ = n.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ServeFrom() observer error = %v", err)
			}
		case <-time.After(time.Second):
			t.Error("observer node did not stop during cleanup")
		}
	})
	return n, observed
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
