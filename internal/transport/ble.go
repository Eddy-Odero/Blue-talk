package transport

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"tinygo.org/x/bluetooth"
)

const (
	blePayloadSize = 20
	// GATT callbacks do not expose a stable peer ID across the supported backends.
	bleFrameHeader = 9
	bleDataSize    = blePayloadSize - bleFrameHeader
	bleQueueSize   = 1024
	bleMaxSessions = 32
	bleCloseFlag   = 1
)

var (
	blueTalkServiceUUID = bluetooth.NewUUID([16]byte{
		0xd5, 0x6a, 0x1b, 0x84, 0x2d, 0x75, 0x4e, 0xa2,
		0x9d, 0x2a, 0x8f, 0x3c, 0x42, 0x54, 0x00, 0x01,
	})
	bleRXCharacteristicUUID = bluetooth.NewUUID([16]byte{
		0xd5, 0x6a, 0x1b, 0x84, 0x2d, 0x75, 0x4e, 0xa2,
		0x9d, 0x2a, 0x8f, 0x3c, 0x42, 0x54, 0x00, 0x02,
	})
	bleTXCharacteristicUUID = bluetooth.NewUUID([16]byte{
		0xd5, 0x6a, 0x1b, 0x84, 0x2d, 0x75, 0x4e, 0xa2,
		0x9d, 0x2a, 0x8f, 0x3c, 0x42, 0x54, 0x00, 0x03,
	})
)

// BLE implements the stream transport over a Blue-talk GATT service.
type BLE struct{}

func (BLE) Name() string {
	return "ble"
}

func (BLE) ValidateAddress(address string) error {
	if _, err := parseBLEMAC(address); err != nil {
		return fmt.Errorf("invalid BLE peer address %q (expected 11:22:33:AA:BB:CC): %w", address, err)
	}
	return nil
}

func (BLE) Listen(name string) (net.Listener, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("BLE advertising name cannot be empty")
	}
	if len(name) > 8 {
		return nil, errors.New("BLE advertising name must be at most 8 bytes")
	}
	for _, char := range name {
		if char < 0x20 || char > 0x7e {
			return nil, errors.New("BLE advertising name must contain printable ASCII characters")
		}
	}
	if err := enableBLE(); err != nil {
		return nil, err
	}

	listener := &bleListener{
		name:     name,
		accepted: make(chan net.Conn, bleMaxSessions),
		done:     make(chan struct{}),
		sessions: make(map[[8]byte]*bleConn),
	}
	bleRuntime.Lock()
	if bleRuntime.listener != nil {
		bleRuntime.Unlock()
		return nil, errors.New("only one BLE listener can run per process")
	}
	bleRuntime.listener = listener
	bleRuntime.Unlock()

	listener.service = &bluetooth.Service{
		UUID: blueTalkServiceUUID,
		Characteristics: []bluetooth.CharacteristicConfig{
			{
				Handle:     &listener.rx,
				UUID:       bleRXCharacteristicUUID,
				Flags:      bluetooth.CharacteristicWritePermission | bluetooth.CharacteristicWriteWithoutResponsePermission,
				WriteEvent: listener.receive,
			},
			{
				Handle: &listener.tx,
				UUID:   bleTXCharacteristicUUID,
				Flags:  bluetooth.CharacteristicNotifyPermission,
			},
		},
	}
	adapter := bluetooth.DefaultAdapter
	if err := adapter.AddService(listener.service); err != nil {
		bleRuntime.Lock()
		bleRuntime.listener = nil
		bleRuntime.Unlock()
		return nil, fmt.Errorf("register BLE GATT service: %w", err)
	}
	advertisement := adapter.DefaultAdvertisement()
	if err := configureBLEAdvertisement(advertisement, name); err != nil {
		_ = adapter.RemoveService(listener.service)
		bleRuntime.Lock()
		bleRuntime.listener = nil
		bleRuntime.Unlock()
		return nil, fmt.Errorf("configure BLE advertisement: %w", err)
	}
	if err := advertisement.Start(); err != nil {
		_ = advertisement.Stop()
		_ = adapter.RemoveService(listener.service)
		bleRuntime.Lock()
		bleRuntime.listener = nil
		bleRuntime.Unlock()
		return nil, fmt.Errorf("start BLE advertisement: %w", err)
	}
	listener.advertisement = advertisement
	return listener, nil
}

func (BLE) Dial(address string, timeout time.Duration) (net.Conn, error) {
	address = strings.TrimSpace(address)
	if err := (BLE{}).ValidateAddress(address); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		return nil, errors.New("BLE dial timeout must be positive")
	}
	if err := enableBLE(); err != nil {
		return nil, err
	}

	peerAddress, _ := parseBLEMAC(address)
	scanResult, err := findBLEPeer(peerAddress, timeout)
	if err != nil {
		return nil, err
	}
	remoteAddress := scanResult.Address.String()
	device, err := bluetooth.DefaultAdapter.Connect(scanResult.Address, bluetooth.ConnectionParams{})
	if err != nil {
		return nil, fmt.Errorf("connect to BLE peer %s: %w", remoteAddress, err)
	}
	connected := true
	defer func() {
		if connected {
			_ = device.Disconnect()
		}
	}()
	services, err := device.DiscoverServices([]bluetooth.UUID{blueTalkServiceUUID})
	if err != nil {
		return nil, fmt.Errorf("discover Blue-talk BLE service: %w", err)
	}
	if len(services) == 0 {
		return nil, errors.New("BLE peer does not provide the Blue-talk service")
	}
	characteristics, err := services[0].DiscoverCharacteristics([]bluetooth.UUID{bleRXCharacteristicUUID, bleTXCharacteristicUUID})
	if err != nil {
		return nil, fmt.Errorf("discover Blue-talk BLE characteristics: %w", err)
	}
	if len(characteristics) != 2 {
		return nil, errors.New("BLE peer is missing a required Blue-talk characteristic")
	}

	var sessionID [8]byte
	if _, err := rand.Read(sessionID[:]); err != nil {
		return nil, fmt.Errorf("create BLE session ID: %w", err)
	}
	conn := newBLEConn(sessionID, "central", remoteAddress, func(value []byte) error {
		n, err := characteristics[0].Write(makeBLEFrame(sessionID, 0, value))
		if err == nil && n != len(value)+bleFrameHeader {
			err = io.ErrShortWrite
		}
		return err
	}, func() error {
		_, writeErr := characteristics[0].Write(makeBLEFrame(sessionID, bleCloseFlag, nil))
		disconnectErr := device.Disconnect()
		return errors.Join(writeErr, disconnectErr)
	})
	if err := characteristics[1].EnableNotifications(func(value []byte) {
		if feedErr := conn.receiveFrame(value); feedErr != nil && !errors.Is(feedErr, net.ErrClosed) {
			conn.finish(feedErr)
		}
	}); err != nil {
		return nil, fmt.Errorf("enable BLE notifications: %w", err)
	}
	connected = false
	return conn, nil
}

// Scan returns Blue-talk peers advertising the service.
func (BLE) Scan(timeout time.Duration) ([]BLEPeer, error) {
	if timeout <= 0 {
		return nil, errors.New("BLE scan timeout must be positive")
	}
	if err := enableBLE(); err != nil {
		return nil, err
	}

	bleRuntime.scanMu.Lock()
	defer bleRuntime.scanMu.Unlock()
	var mu sync.Mutex
	peers := make(map[string]BLEPeer)
	timer := time.AfterFunc(timeout, func() {
		_ = bluetooth.DefaultAdapter.StopScan()
	})
	err := bluetooth.DefaultAdapter.Scan(func(_ *bluetooth.Adapter, result bluetooth.ScanResult) {
		if !isBlueTalkAdvertisement(result) {
			return
		}
		peer := BLEPeer{
			Name:    blueTalkAdvertisementName(result),
			Address: result.Address.String(),
			RSSI:    result.RSSI,
		}
		mu.Lock()
		peers[peer.Address] = peer
		mu.Unlock()
	})
	timer.Stop()
	if err != nil {
		return nil, fmt.Errorf("scan for BLE peers: %w", err)
	}
	mu.Lock()
	defer mu.Unlock()
	result := make([]BLEPeer, 0, len(peers))
	for _, peer := range peers {
		result = append(result, peer)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Address < result[j].Address
	})
	return result, nil
}

// BLEPeer describes a Blue-talk GATT service found during scanning.
type BLEPeer struct {
	Name    string
	Address string
	RSSI    int16
}

func findBLEPeer(address bluetooth.MAC, timeout time.Duration) (bluetooth.ScanResult, error) {
	bleRuntime.scanMu.Lock()
	defer bleRuntime.scanMu.Unlock()
	resultCh := make(chan bluetooth.ScanResult, 1)
	timer := time.AfterFunc(timeout, func() {
		_ = bluetooth.DefaultAdapter.StopScan()
	})
	err := bluetooth.DefaultAdapter.Scan(func(_ *bluetooth.Adapter, result bluetooth.ScanResult) {
		if result.Address.MAC != address || !isBlueTalkAdvertisement(result) {
			return
		}
		select {
		case resultCh <- result:
			_ = bluetooth.DefaultAdapter.StopScan()
		default:
		}
	})
	timer.Stop()
	if err != nil {
		return bluetooth.ScanResult{}, fmt.Errorf("scan for BLE peer %s: %w", address, err)
	}
	select {
	case result := <-resultCh:
		return result, nil
	default:
		return bluetooth.ScanResult{}, fmt.Errorf("Blue-talk BLE peer %s was not found before the %s timeout", address, timeout)
	}
}

func parseBLEMAC(address string) (bluetooth.MAC, error) {
	return bluetooth.ParseMAC(strings.ToUpper(strings.TrimSpace(address)))
}

func enableBLE() error {
	bleRuntime.Lock()
	defer bleRuntime.Unlock()
	if bleRuntime.enabled {
		return nil
	}
	if err := bluetooth.DefaultAdapter.Enable(); err != nil {
		return fmt.Errorf("enable Bluetooth adapter: %w", err)
	}
	bleRuntime.enabled = true
	return nil
}

var bleRuntime = struct {
	sync.Mutex
	scanMu   sync.Mutex
	enabled  bool
	listener *bleListener
}{}

type bleListener struct {
	name          string
	service       *bluetooth.Service
	advertisement *bluetooth.Advertisement
	rx            bluetooth.Characteristic
	tx            bluetooth.Characteristic
	accepted      chan net.Conn
	done          chan struct{}
	mu            sync.Mutex
	sessions      map[[8]byte]*bleConn
	closeOnce     sync.Once
	closeErr      error
}

func (l *bleListener) receive(_ bluetooth.Connection, _ int, value []byte) {
	sessionID, flags, payload, err := parseBLEFrame(value)
	if err != nil {
		return
	}
	l.mu.Lock()
	if l.sessions == nil {
		l.mu.Unlock()
		return
	}
	conn := l.sessions[sessionID]
	if flags == bleCloseFlag {
		delete(l.sessions, sessionID)
		l.mu.Unlock()
		if conn != nil {
			conn.finish(io.EOF)
		}
		return
	}
	if flags != 0 || len(payload) == 0 {
		l.mu.Unlock()
		return
	}
	if conn == nil {
		if len(l.sessions) >= bleMaxSessions {
			l.mu.Unlock()
			_, _ = l.tx.Write(makeBLEFrame(sessionID, bleCloseFlag, nil))
			return
		}
		conn = newBLEConn(sessionID, l.name, "BLE peer", func(packet []byte) error {
			n, err := l.tx.Write(makeBLEFrame(sessionID, 0, packet))
			if err == nil && n != len(packet)+bleFrameHeader {
				err = io.ErrShortWrite
			}
			return err
		}, func() error {
			l.mu.Lock()
			if l.sessions[sessionID] == conn {
				delete(l.sessions, sessionID)
			}
			l.mu.Unlock()
			frame := makeBLEFrame(sessionID, bleCloseFlag, nil)
			n, err := l.tx.Write(frame)
			if err == nil && n != len(frame) {
				err = io.ErrShortWrite
			}
			return err
		})
		l.sessions[sessionID] = conn
		select {
		case l.accepted <- conn:
		default:
			delete(l.sessions, sessionID)
			conn.finish(errors.New("BLE listener accept queue is full"))
			l.mu.Unlock()
			_, _ = l.tx.Write(makeBLEFrame(sessionID, bleCloseFlag, nil))
			return
		}
	}
	l.mu.Unlock()
	if err := conn.feed(payload); err != nil && !errors.Is(err, net.ErrClosed) {
		conn.finish(err)
	}
}

func (l *bleListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.accepted:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *bleListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.done)
		l.mu.Lock()
		sessions := l.sessions
		l.sessions = nil
		l.mu.Unlock()
		for _, conn := range sessions {
			conn.finish(net.ErrClosed)
		}
		bleRuntime.Lock()
		if bleRuntime.listener == l {
			bleRuntime.listener = nil
		}
		bleRuntime.Unlock()
		if l.advertisement != nil {
			l.closeErr = errors.Join(l.closeErr, l.advertisement.Stop())
		}
		if l.service != nil {
			l.closeErr = errors.Join(l.closeErr, bluetooth.DefaultAdapter.RemoveService(l.service))
		}
	})
	return l.closeErr
}

func (l *bleListener) Addr() net.Addr {
	return bleAddr(l.name)
}

type bleConn struct {
	sessionID  [8]byte
	localAddr  net.Addr
	remoteAddr net.Addr
	write      func([]byte) error
	closeFn    func() error
	incoming   chan []byte
	done       chan struct{}
	wake       chan struct{}
	mu         sync.Mutex
	readBuffer []byte
	readErr    error
	readDL     time.Time
	writeDL    time.Time
	writeMu    sync.Mutex
	finishOnce sync.Once
	closeOnce  sync.Once
	closeErr   error
}

func newBLEConn(sessionID [8]byte, local, remote string, write func([]byte) error, closeFn func() error) *bleConn {
	return &bleConn{
		sessionID:  sessionID,
		localAddr:  bleAddr(local),
		remoteAddr: bleAddr(remote),
		write:      write,
		closeFn:    closeFn,
		incoming:   make(chan []byte, bleQueueSize),
		done:       make(chan struct{}),
		wake:       make(chan struct{}, 1),
	}
}

func (c *bleConn) feed(value []byte) error {
	if len(value) == 0 {
		return nil
	}
	if len(value) > bleDataSize {
		return fmt.Errorf("BLE stream segment exceeds %d-byte payload limit", bleDataSize)
	}
	packet := append([]byte(nil), value...)
	select {
	case c.incoming <- packet:
		return nil
	case <-c.done:
		return net.ErrClosed
	}
}

func (c *bleConn) receiveFrame(frame []byte) error {
	sessionID, flags, payload, err := parseBLEFrame(frame)
	if err != nil {
		return err
	}
	if sessionID != c.sessionID {
		return nil
	}
	if flags == bleCloseFlag {
		c.finish(io.EOF)
		return nil
	}
	if flags != 0 {
		return fmt.Errorf("unknown BLE frame flags %d", flags)
	}
	return c.feed(payload)
}

func (c *bleConn) finish(err error) {
	c.finishOnce.Do(func() {
		c.mu.Lock()
		c.readErr = err
		c.mu.Unlock()
		close(c.done)
	})
}

func (c *bleConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		c.mu.Lock()
		if len(c.readBuffer) > 0 {
			n := copy(p, c.readBuffer)
			c.readBuffer = c.readBuffer[n:]
			c.mu.Unlock()
			return n, nil
		}
		deadline := c.readDL
		c.mu.Unlock()
		select {
		case <-c.done:
			select {
			case packet := <-c.incoming:
				c.mu.Lock()
				c.readBuffer = append(c.readBuffer, packet...)
				c.mu.Unlock()
				continue
			default:
			}
			c.mu.Lock()
			err := c.readErr
			c.mu.Unlock()
			if err == nil {
				return 0, io.EOF
			}
			if errors.Is(err, net.ErrClosed) {
				return 0, net.ErrClosed
			}
			return 0, err
		default:
		}

		select {
		case packet := <-c.incoming:
			c.mu.Lock()
			c.readBuffer = append(c.readBuffer, packet...)
			c.mu.Unlock()
			continue
		case <-c.done:
			continue
		case <-c.wake:
			continue
		case <-deadlineChannel(deadline):
			select {
			case <-c.done:
				continue
			default:
			}
			c.mu.Lock()
			currentDeadline := c.readDL
			c.mu.Unlock()
			if currentDeadline.IsZero() || time.Now().Before(currentDeadline) {
				continue
			}
			return 0, os.ErrDeadlineExceeded
		}
	}
}

func (c *bleConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	select {
	case <-c.done:
		return 0, net.ErrClosed
	default:
	}
	written := 0
	for written < len(p) {
		c.mu.Lock()
		deadline := c.writeDL
		c.mu.Unlock()
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return written, os.ErrDeadlineExceeded
		}
		end := written + bleDataSize
		if end > len(p) {
			end = len(p)
		}
		if err := c.write(p[written:end]); err != nil {
			return written, fmt.Errorf("write BLE packet: %w", err)
		}
		written = end
	}
	return written, nil
}

func (c *bleConn) Close() error {
	c.closeOnce.Do(func() {
		if c.closeFn != nil {
			c.closeErr = c.closeFn()
		}
		c.finish(net.ErrClosed)
	})
	return c.closeErr
}

func (c *bleConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *bleConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *bleConn) SetDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.readDL = deadline
	c.writeDL = deadline
	c.mu.Unlock()
	c.signalWake()
	return nil
}

func (c *bleConn) SetReadDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.readDL = deadline
	c.mu.Unlock()
	c.signalWake()
	return nil
}

func (c *bleConn) SetWriteDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.writeDL = deadline
	c.mu.Unlock()
	return nil
}

func (c *bleConn) signalWake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func deadlineChannel(deadline time.Time) <-chan time.Time {
	if deadline.IsZero() {
		return nil
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		return time.After(0)
	}
	return time.After(delay)
}

type bleAddr string

func (a bleAddr) Network() string { return "ble" }
func (a bleAddr) String() string  { return string(a) }

func makeBLEFrame(sessionID [8]byte, flags byte, payload []byte) []byte {
	frame := make([]byte, bleFrameHeader+len(payload))
	copy(frame, sessionID[:])
	frame[8] = flags
	copy(frame[bleFrameHeader:], payload)
	return frame
}

func parseBLEFrame(frame []byte) ([8]byte, byte, []byte, error) {
	var sessionID [8]byte
	if len(frame) < bleFrameHeader || len(frame) > blePayloadSize {
		return sessionID, 0, nil, fmt.Errorf("invalid BLE frame length %d", len(frame))
	}
	copy(sessionID[:], frame[:len(sessionID)])
	return sessionID, frame[8], frame[bleFrameHeader:], nil
}
