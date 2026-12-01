package node

import (
	"testing"
)

func TestTCPHandshake(t *testing.T) {
	n, err := Listen("127.0.0.1:0", "node-a")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer n.Close()

	address := n.Listener.Addr().String()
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

	ack, err := Dial(address, "node-b", "node-a", "hello-1", "Hello!")
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	if ack.Type != AckType {
		t.Fatalf("acknowledgement type = %q, want %q", ack.Type, AckType)
	}
	if ack.ID != "hello-1" {
		t.Fatalf("acknowledgement ID = %q, want hello-1", ack.ID)
	}

	accepted := <-result
	if accepted.err != nil {
		t.Fatalf("AcceptOne() error = %v", accepted.err)
	}
	if accepted.incomingID != "hello-1" {
		t.Fatalf("incoming message ID = %q, want hello-1", accepted.incomingID)
	}
}
