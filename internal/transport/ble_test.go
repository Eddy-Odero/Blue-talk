package transport

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func TestBLEConnStreamsDataAcrossPackets(t *testing.T) {
	var written bytes.Buffer
	conn := newBLEConn([8]byte{1}, "local", "remote", func(packet []byte) error {
		if len(packet) > bleDataSize {
			t.Fatalf("write segment length = %d, want at most %d", len(packet), bleDataSize)
		}
		_, err := written.Write(packet)
		return err
	}, nil)
	defer conn.Close()

	payload := bytes.Repeat([]byte("bluetooth-stream-"), 4)
	n, err := conn.Write(payload)
	if err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if n != len(payload) {
		t.Fatalf("Write() = %d bytes, want %d", n, len(payload))
	}
	if !bytes.Equal(written.Bytes(), payload) {
		t.Fatalf("written bytes = %q, want %q", written.Bytes(), payload)
	}

	for start := 0; start < len(payload); start += bleDataSize {
		end := start + bleDataSize
		if end > len(payload) {
			end = len(payload)
		}
		if err := conn.feed(payload[start:end]); err != nil {
			t.Fatalf("feed() error = %v", err)
		}
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("ReadFull() error = %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read bytes = %q, want %q", got, payload)
	}
}

func TestBLEConnReadDeadlineAndClose(t *testing.T) {
	conn := newBLEConn([8]byte{1}, "local", "remote", func([]byte) error { return nil }, nil)
	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v", err)
	}
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read() error = %v, want deadline exceeded", err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Read() after Close() error = %v, want net.ErrClosed", err)
	}
	if err := conn.feed([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("feed() after Close() error = %v, want net.ErrClosed", err)
	}
}

func TestBLEValidatesPeerAddressAndAdvertisementName(t *testing.T) {
	network := BLE{}
	if err := network.ValidateAddress("11:22:33:aa:bb:cc"); err != nil {
		t.Fatalf("ValidateAddress() error = %v", err)
	}
	if err := network.ValidateAddress("not-a-mac"); err == nil {
		t.Fatal("ValidateAddress() accepted an invalid BLE address")
	}
	for _, name := range []string{"", "BlueTalkTooLong", "bad\nname"} {
		if _, err := network.Listen(name); err == nil {
			t.Errorf("Listen(%q) error = nil, want invalid-name error", name)
		}
	}
}

func TestBLEFrameRoundTripAndInvalidLength(t *testing.T) {
	sessionID := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	frame := makeBLEFrame(sessionID, 0, []byte("payload"))
	gotID, flags, payload, err := parseBLEFrame(frame)
	if err != nil {
		t.Fatalf("parseBLEFrame() error = %v", err)
	}
	if gotID != sessionID || flags != 0 || string(payload) != "payload" {
		t.Fatalf("parseBLEFrame() = %v, %d, %q", gotID, flags, payload)
	}
	if _, _, _, err := parseBLEFrame([]byte{1, 2, 3}); err == nil {
		t.Fatal("parseBLEFrame() accepted a truncated frame")
	}
}

func TestBLEListenerSeparatesSessionsAndClosesThem(t *testing.T) {
	listener := &bleListener{
		accepted: make(chan net.Conn, bleMaxSessions),
		done:     make(chan struct{}),
		sessions: make(map[[8]byte]*bleConn),
	}
	firstID := [8]byte{1}
	secondID := [8]byte{2}
	listener.receive(0, 0, makeBLEFrame(firstID, 0, []byte("first")))
	listener.receive(0, 0, makeBLEFrame(secondID, 0, []byte("second")))

	first, err := listener.Accept()
	if err != nil {
		t.Fatalf("Accept() first session error = %v", err)
	}
	second, err := listener.Accept()
	if err != nil {
		t.Fatalf("Accept() second session error = %v", err)
	}
	for _, test := range []struct {
		conn net.Conn
		want string
	}{{first, "first"}, {second, "second"}} {
		data := make([]byte, len(test.want))
		if _, err := io.ReadFull(test.conn, data); err != nil {
			t.Fatalf("ReadFull() error = %v", err)
		}
		if string(data) != test.want {
			t.Fatalf("read data = %q, want %q", data, test.want)
		}
	}

	listener.receive(0, 0, makeBLEFrame(firstID, bleCloseFlag, nil))
	if _, err := first.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("Read() after remote close error = %v, want EOF", err)
	}
	if err := second.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v", err)
	}
	if _, err := second.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("second session read error = %v, want independent live session timeout", err)
	}
}
