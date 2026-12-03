package storage

import (
	"path/filepath"
	"testing"

	"Blue-talk/internal/message"
)

func TestQueuePersistsAndRemovesMessages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "queue.json")
	queue, err := OpenQueue(path)
	if err != nil {
		t.Fatalf("OpenQueue() error = %v", err)
	}

	first := message.Message{Type: "message", ID: "message-1", Source: "node-a", Destination: "node-c", TTL: 7, Payload: "offline"}
	second := message.Message{Type: "message", ID: "message-2", Source: "node-a", Destination: "node-d", TTL: 6, Payload: "also offline"}
	if err := queue.Enqueue(first); err != nil {
		t.Fatalf("Enqueue(first) error = %v", err)
	}
	if err := queue.Enqueue(first); err != nil {
		t.Fatalf("Enqueue(duplicate) error = %v", err)
	}
	if err := queue.Enqueue(second); err != nil {
		t.Fatalf("Enqueue(second) error = %v", err)
	}

	reopened, err := OpenQueue(path)
	if err != nil {
		t.Fatalf("OpenQueue(reopen) error = %v", err)
	}
	pending := reopened.Pending()
	if len(pending) != 2 || pending[0] != first || pending[1] != second {
		t.Fatalf("Pending() = %+v, want the two stored messages in order", pending)
	}

	if err := reopened.Remove(first.Source, first.ID); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	afterRemove, err := OpenQueue(path)
	if err != nil {
		t.Fatalf("OpenQueue(after remove) error = %v", err)
	}
	if pending := afterRemove.Pending(); len(pending) != 1 || pending[0] != second {
		t.Fatalf("Pending() after remove = %+v, want only second message", pending)
	}
}

func TestQueueRequiresPath(t *testing.T) {
	if _, err := OpenQueue(""); err == nil {
		t.Fatal("OpenQueue(\"\") error = nil, want validation error")
	}
}
