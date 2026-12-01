package message

import (
	"bytes"
	"testing"
)

func TestEncodeDecode(t *testing.T) {
	want := Message{
		Type:        "message",
		ID:          "message-1",
		Source:      "node-a",
		Destination: "node-b",
		TTL:         8,
		Payload:     "Hello!",
	}

	var buf bytes.Buffer
	if err := Encode(&buf, want); err != nil {
		t.Fatalf("Encode() error = %v", err)
	}

	got, err := Decode(&buf)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if got != want {
		t.Fatalf("Decode() = %+v, want %+v", got, want)
	}
}
