package filetransfer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"Blue-talk/internal/message"
)

func TestSenderChunksAndReceiverReassemblesFile(t *testing.T) {
	sourceDir := t.TempDir()
	path := filepath.Join(sourceDir, "payload.bin")
	want := bytes.Repeat([]byte("blue-talk"), ChunkSize/9+37)
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	sender, err := NewSender(path, "node-a", "node-c")
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	defer sender.Close()
	receiver, err := NewReceiver(filepath.Join(t.TempDir(), "received"))
	if err != nil {
		t.Fatalf("NewReceiver() error = %v", err)
	}
	defer receiver.Close()

	var saved string
	for {
		msg, ok, err := sender.Next()
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		if !ok {
			break
		}
		handled, path, err := receiver.Handle(msg)
		if err != nil {
			t.Fatalf("Handle() error = %v", err)
		}
		if !handled {
			t.Fatal("Handle() reported a file chunk as an ordinary message")
		}
		if path != "" {
			saved = path
		}
	}
	got, err := os.ReadFile(saved)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", saved, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("received file size = %d, want %d bytes", len(got), len(want))
	}
}

func TestReceiverRejectsPathTraversalAndCorruptChunks(t *testing.T) {
	receiver, err := NewReceiver(t.TempDir())
	if err != nil {
		t.Fatalf("NewReceiver() error = %v", err)
	}
	defer receiver.Close()

	for _, payload := range []string{
		payloadPrefix + `{"transfer_id":"t","filename":"../escape","file_size":0,"index":0,"count":1,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","data":""}`,
		payloadPrefix + `{"transfer_id":"t","filename":"safe.txt","file_size":2,"index":0,"count":1,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","data":"eA=="}`,
	} {
		_, _, err := receiver.Handle(message.Message{Source: "node-a", Destination: "node-b", Payload: payload})
		if err == nil {
			t.Fatal("Handle() error = nil for invalid file chunk")
		}
	}
}

func TestReceiverDoesNotOverwriteExistingFile(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(target, []byte("keep"), 0600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	receiver, err := NewReceiver(dir)
	if err != nil {
		t.Fatalf("NewReceiver() error = %v", err)
	}
	defer receiver.Close()

	sender, err := NewSender(target, "node-a", "node-b")
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	defer sender.Close()
	chunk, ok, err := sender.Next()
	if err != nil || !ok {
		t.Fatalf("Next() = %v, %v; want one chunk", ok, err)
	}
	_, _, err = receiver.Handle(chunk)
	if err == nil {
		t.Fatal("Handle() error = nil when the output file already exists")
	}
	if !errors.Is(err, os.ErrExist) {
		var pathError *os.PathError
		if !errors.As(err, &pathError) {
			t.Fatalf("Handle() error = %v, want existing-file error", err)
		}
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "keep" {
		t.Fatalf("existing file = %q, error = %v; want unchanged contents", got, err)
	}
}
