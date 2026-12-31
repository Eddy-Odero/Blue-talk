package transport

import (
	"io"
	"testing"
	"time"
)

func TestTCPListenerAndDialExchangeData(t *testing.T) {
	network := TCP{}
	listener, err := network.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer listener.Close()

	received := make(chan string, 1)
	serverErrors := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErrors <- err
			return
		}
		defer conn.Close()
		data := make([]byte, len("wifi transport"))
		if _, err := io.ReadFull(conn, data); err != nil {
			serverErrors <- err
			return
		}
		received <- string(data)
	}()

	conn, err := network.Dial(listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	if _, err := conn.Write([]byte("wifi transport")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	select {
	case err := <-serverErrors:
		t.Fatalf("server exchange error = %v", err)
	case got := <-received:
		if got != "wifi transport" {
			t.Fatalf("received %q, want wifi transport", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for TCP transport data")
	}
}

func TestSelectWiFiUsesIPTransport(t *testing.T) {
	for _, name := range []string{"tcp", "wifi", " WiFi "} {
		selected, err := Select(name)
		if err != nil {
			t.Fatalf("Select(%q) error = %v", name, err)
		}
		if selected.Name() != "tcp" {
			t.Fatalf("Select(%q).Name() = %q, want tcp", name, selected.Name())
		}
	}
	for _, name := range []string{"ble", "bluetooth"} {
		selected, err := Select(name)
		if err != nil {
			t.Fatalf("Select(%q) error = %v", name, err)
		}
		if selected.Name() != "ble" {
			t.Fatalf("Select(%q).Name() = %q, want ble", name, selected.Name())
		}
	}
}

func TestTCPDialRequiresPositiveTimeout(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		if _, err := (TCP{}).Dial("127.0.0.1:1", timeout); err == nil {
			t.Fatalf("Dial() with timeout %s error = nil, want validation error", timeout)
		}
	}
}
