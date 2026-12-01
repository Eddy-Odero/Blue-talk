package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	multicastAddress      = "239.255.77.77:47777"
	announcementInterval  = 2 * time.Second
	readPollInterval      = 250 * time.Millisecond
	announcementVersion   = 1
	maximumAnnouncementID = 128
)

type Peer struct {
	ID      string
	Address string
}

type announcement struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
	Address string `json:"address"`
}

type Service struct {
	conn   *net.UDPConn
	local  Peer
	onPeer func(Peer)
	done   chan struct{}
	err    error
	once   sync.Once
}

// AdvertiseAddress returns a reachable IPv4 TCP endpoint for the given
// listener. An explicit address can be supplied when automatic interface
// selection is not suitable.
func AdvertiseAddress(listener net.Addr, explicit string) (string, error) {
	if explicit != "" {
		if err := validateAddress(explicit); err != nil {
			return "", err
		}
		return explicit, nil
	}

	tcpAddr, ok := listener.(*net.TCPAddr)
	if !ok {
		return "", fmt.Errorf("unsupported listener address %T", listener)
	}
	ip := tcpAddr.IP
	if ip == nil || ip.IsUnspecified() {
		var err error
		ip, err = localIPv4()
		if err != nil {
			return "", err
		}
	}
	address := net.JoinHostPort(ip.String(), strconv.Itoa(tcpAddr.Port))
	if err := validateAddress(address); err != nil {
		return "", err
	}
	return address, nil
}

// Start joins the local discovery multicast group and periodically announces
// the node's TCP endpoint. Each newly seen peer is reported to onPeer.
func Start(ctx context.Context, local Peer, onPeer func(Peer)) (*Service, error) {
	if ctx == nil {
		return nil, errors.New("discovery context cannot be nil")
	}
	if local.ID == "" || len(local.ID) > maximumAnnouncementID {
		return nil, errors.New("node ID must contain between 1 and 128 characters")
	}
	if err := validateAddress(local.Address); err != nil {
		return nil, fmt.Errorf("invalid advertised address: %w", err)
	}

	group, err := net.ResolveUDPAddr("udp4", multicastAddress)
	if err != nil {
		return nil, fmt.Errorf("resolve discovery multicast address: %w", err)
	}
	conn, err := net.ListenMulticastUDP("udp4", nil, group)
	if err != nil {
		return nil, fmt.Errorf("listen for UDP peer discovery: %w", err)
	}
	if err := conn.SetReadBuffer(64 * 1024); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("set discovery read buffer: %w", err)
	}

	service := &Service{
		conn:   conn,
		local:  local,
		onPeer: onPeer,
		done:   make(chan struct{}),
	}
	go service.run(ctx, group)
	return service, nil
}

func (s *Service) run(ctx context.Context, group *net.UDPAddr) {
	s.err = s.runLoop(ctx, group)
	_ = s.conn.Close()
	close(s.done)
}

func (s *Service) runLoop(ctx context.Context, group *net.UDPAddr) error {
	packet, err := json.Marshal(announcement{
		Version: announcementVersion,
		ID:      s.local.ID,
		Address: s.local.Address,
	})
	if err != nil {
		return fmt.Errorf("encode discovery announcement: %w", err)
	}

	if _, err := s.conn.WriteToUDP(packet, group); err != nil {
		return fmt.Errorf("send discovery announcement: %w", err)
	}
	ticker := time.NewTicker(announcementInterval)
	defer ticker.Stop()

	buffer := make([]byte, 2048)
	seen := make(map[string]string)
	for {
		if err := s.conn.SetReadDeadline(time.Now().Add(readPollInterval)); err != nil {
			return fmt.Errorf("set discovery read deadline: %w", err)
		}
		n, _, err := s.conn.ReadFromUDP(buffer)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
					if _, err := s.conn.WriteToUDP(packet, group); err != nil {
						return fmt.Errorf("send discovery announcement: %w", err)
					}
				default:
				}
				continue
			}
			return fmt.Errorf("receive discovery announcement: %w", err)
		}

		peer, err := decodeAnnouncement(buffer[:n])
		if err != nil || peer.ID == s.local.ID {
			continue
		}
		previousAddress, known := seen[peer.ID]
		seen[peer.ID] = peer.Address
		if (!known || previousAddress != peer.Address) && s.onPeer != nil {
			s.onPeer(peer)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := s.conn.WriteToUDP(packet, group); err != nil {
				return fmt.Errorf("send discovery announcement: %w", err)
			}
		default:
		}
	}
}

func (s *Service) Done() <-chan struct{} {
	return s.done
}

// Err returns the discovery loop error after Done has been closed.
func (s *Service) Err() error {
	<-s.done
	return s.err
}

// Close stops the discovery service and waits for its receive loop to exit.
func (s *Service) Close() error {
	s.once.Do(func() {
		_ = s.conn.Close()
	})
	return s.Err()
}

func decodeAnnouncement(packet []byte) (Peer, error) {
	var message announcement
	if err := json.Unmarshal(packet, &message); err != nil {
		return Peer{}, fmt.Errorf("decode announcement: %w", err)
	}
	if message.Version != announcementVersion {
		return Peer{}, fmt.Errorf("unsupported announcement version %d", message.Version)
	}
	if message.ID == "" || len(message.ID) > maximumAnnouncementID {
		return Peer{}, errors.New("announcement has an invalid node ID")
	}
	if err := validateAddress(message.Address); err != nil {
		return Peer{}, fmt.Errorf("announcement has an invalid address: %w", err)
	}
	return Peer{ID: message.ID, Address: message.Address}, nil
}

func validateAddress(address string) error {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("address must be host:port: %w", err)
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.To4() == nil || ip.IsUnspecified() || ip.IsMulticast() {
		return errors.New("address host must be a specific IPv4 address")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("address port must be between 1 and 65535")
	}
	return nil
}

func localIPv4() (net.IP, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("list network interfaces: %w", err)
	}
	var fallback net.IP
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, address := range addresses {
			var ip net.IP
			switch value := address.(type) {
			case *net.IPNet:
				ip = value.IP
			case *net.IPAddr:
				ip = value.IP
			}
			ip = ip.To4()
			if ip == nil || ip.IsUnspecified() || ip.IsLoopback() {
				continue
			}
			if !ip.IsLinkLocalUnicast() {
				if ip[0] == 10 ||
					(ip[0] == 172 && ip[1] >= 16 && ip[1] <= 31) ||
					(ip[0] == 192 && ip[1] == 168) {
					return ip, nil
				}
				if fallback == nil {
					fallback = ip
				}
			}
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, errors.New("no usable IPv4 address found; set --advertise explicitly")
}
