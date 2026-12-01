package discovery

import (
	"encoding/json"
	"net"
	"testing"
)

func TestDecodeAnnouncement(t *testing.T) {
	packet, err := json.Marshal(announcement{
		Version: announcementVersion,
		ID:      "node-a",
		Address: "192.168.1.10:7000",
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	got, err := decodeAnnouncement(packet)
	if err != nil {
		t.Fatalf("decodeAnnouncement() error = %v", err)
	}
	if got != (Peer{ID: "node-a", Address: "192.168.1.10:7000"}) {
		t.Fatalf("decodeAnnouncement() = %+v", got)
	}
}

func TestDecodeAnnouncementRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		data announcement
	}{
		{
			name: "unsupported version",
			data: announcement{Version: announcementVersion + 1, ID: "node-a", Address: "192.168.1.10:7000"},
		},
		{
			name: "empty node ID",
			data: announcement{Version: announcementVersion, Address: "192.168.1.10:7000"},
		},
		{
			name: "invalid address",
			data: announcement{Version: announcementVersion, ID: "node-a", Address: "not-an-address"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			packet, err := json.Marshal(test.data)
			if err != nil {
				t.Fatalf("json.Marshal() error = %v", err)
			}
			if _, err := decodeAnnouncement(packet); err == nil {
				t.Fatal("decodeAnnouncement() error = nil, want validation error")
			}
		})
	}
}

func TestAdvertiseAddress(t *testing.T) {
	listener := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 7000}
	got, err := AdvertiseAddress(listener, "")
	if err != nil {
		t.Fatalf("AdvertiseAddress() error = %v", err)
	}
	if got != "127.0.0.1:7000" {
		t.Fatalf("AdvertiseAddress() = %q, want 127.0.0.1:7000", got)
	}

	got, err = AdvertiseAddress(listener, "192.168.1.20:7001")
	if err != nil {
		t.Fatalf("AdvertiseAddress() with explicit address error = %v", err)
	}
	if got != "192.168.1.20:7001" {
		t.Fatalf("AdvertiseAddress() with explicit address = %q", got)
	}
}

func TestAdvertiseAddressRejectsInvalidExplicitAddress(t *testing.T) {
	_, err := AdvertiseAddress(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 7000}, "0.0.0.0:7000")
	if err == nil {
		t.Fatal("AdvertiseAddress() error = nil, want invalid address error")
	}
}
