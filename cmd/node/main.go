package main

import (
	"context"
	"crypto/ecdh"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"Blue-talk/internal/discovery"
	"Blue-talk/internal/e2e"
	"Blue-talk/internal/filetransfer"
	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
	"Blue-talk/internal/routing"
	"Blue-talk/internal/storage"
	"Blue-talk/internal/transport"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "listen":
		runListen(os.Args[2:])
	case "dial":
		runDial(os.Args[2:])
	case "send-file":
		runSendFile(os.Args[2:])
	case "scan":
		runBLEScan(os.Args[2:])
	case "keygen":
		runKeygen(os.Args[2:])
	case "fingerprint":
		runFingerprint(os.Args[2:])
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  blue-talk listen [--address <host:port|BLE-name>] --id <node-id> [--transport tcp|wifi|ble] [--advertise <ip:port>] [--no-discovery] [--peer <id=transport-address>] [--route <destination=next-hop>] [--queue <file>] [--private-key <file>]")
	fmt.Println("  blue-talk dial --address <host:port|BLE-MAC> --id <message-id> --source <node-id> --destination <node-id> [--transport tcp|wifi|ble] [--payload <text>] [--count <n>] [--encrypt-to <public-key>]")
	fmt.Println("  blue-talk send-file --address <host:port|BLE-MAC> --source <node-id> --destination <node-id> --file <path> [--transport tcp|wifi|ble] [--encrypt-to <public-key>]")
	fmt.Println("  blue-talk scan [--transport ble] [--timeout 10s]")
	fmt.Println("  blue-talk keygen --private-key <file> [--public-key <file>]")
	fmt.Println("  blue-talk fingerprint --public-key <file>")
}

type peerFlags []string

func (p *peerFlags) String() string {
	return strings.Join(*p, ",")
}

func (p *peerFlags) Set(value string) error {
	*p = append(*p, value)
	return nil
}

type routeFlags []string

func (r *routeFlags) String() string {
	return strings.Join(*r, ",")
}

func (r *routeFlags) Set(value string) error {
	*r = append(*r, value)
	return nil
}

func runListen(args []string) {
	fs := flag.NewFlagSet("listen", flag.ExitOnError)
	address := fs.String("address", "", "TCP listen address or BLE advertising name (up to 8 characters)")
	transportName := fs.String("transport", "tcp", "connection transport: tcp, wifi (TCP over Wi-Fi), or ble")
	id := fs.String("id", "node-a", "node ID")
	advertise := fs.String("advertise", "", "TCP address to advertise to discovered peers")
	noDiscovery := fs.Bool("no-discovery", false, "disable UDP peer discovery")
	queueFile := fs.String("queue", "", "persistent offline message queue file (default per-node user config file)")
	filesDir := fs.String("files-dir", "received", "directory for completed incoming files")
	privateKeyPath := fs.String("private-key", "", "X25519 private key for decrypting end-to-end encrypted messages")
	var peers peerFlags
	fs.Var(&peers, "peer", "configured neighbor in id=transport-address format; repeat for multiple peers")
	var routes routeFlags
	fs.Var(&routes, "route", "next hop in destination=peer-id format; repeat for multiple routes")
	fs.Parse(args)

	configuredPeers, err := flagValuesFromEnv("BLUETALK_PEERS")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	peers = append(peers, configuredPeers...)
	configuredRoutes, err := flagValuesFromEnv("BLUETALK_ROUTES")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	routes = append(routes, configuredRoutes...)

	network, err := transport.Select(*transportName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *address == "" {
		if network.Name() == "ble" {
			*address = *id
		} else {
			*address = "127.0.0.1:7000"
		}
	}
	var privateKey *ecdh.PrivateKey
	if *privateKeyPath != "" {
		privateKey, err = e2e.LoadPrivateKeyFile(*privateKeyPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	n, err := node.ListenWithTransport(network, *address, *id)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer n.Close()

	queuePath := *queueFile
	if queuePath == "" {
		queuePath, err = storage.DefaultQueuePath(n.ID)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	queue, err := storage.OpenQueue(queuePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fileReceiver, err := filetransfer.NewReceiver(*filesDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer fileReceiver.Close()
	router, err := routing.NewWithTransportAndQueueAndHandler(n.ID, network, queue, func(incoming message.Message) error {
		if e2e.IsEncrypted(incoming.Payload) {
			if privateKey == nil {
				return fmt.Errorf("message %s is encrypted; restart this node with --private-key", incoming.ID)
			}
			plaintext, err := e2e.Decrypt(privateKey, incoming.Payload, e2e.Context{
				ID:          incoming.ID,
				Source:      incoming.Source,
				Destination: incoming.Destination,
			})
			if err != nil {
				return fmt.Errorf("decrypt message %s: %w", incoming.ID, err)
			}
			incoming.Payload = plaintext
		}
		handled, savedPath, err := fileReceiver.Handle(incoming)
		if err != nil {
			return err
		}
		if handled {
			if savedPath != "" {
				fmt.Printf("Received file: %s\n", savedPath)
			}
			return nil
		}
		fmt.Printf("Received: %+v\n", incoming)
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer router.Close()
	fmt.Printf("Offline message queue: %s (%d pending)\n", queuePath, queue.Len())
	for _, peerSpec := range peers {
		peerID, peerAddress, err := routing.ParsePeerWithTransport(peerSpec, network)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if err := router.AddPeer(peerID, peerAddress); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	for _, routeSpec := range routes {
		destination, nextHop, err := routing.ParseRoute(routeSpec)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if err := router.AddRoute(destination, nextHop); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("Listening on %s as %s (Ctrl+C to stop)\n", n.Listener.Addr(), n.ID)

	var discoveryService *discovery.Service
	discoveryEnabled := !*noDiscovery && network.Name() != "ble"
	if !*noDiscovery && network.Name() == "ble" {
		fmt.Println("BLE transport uses BLE scanning; UDP discovery is disabled.")
	}
	if discoveryEnabled {
		advertiseAddress, err := discovery.AdvertiseAddress(n.Listener.Addr(), *advertise)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		discoveryService, err = discovery.Start(ctx, discovery.Peer{ID: n.ID, Address: advertiseAddress}, func(peer discovery.Peer) {
			fmt.Printf("Discovered peer: %s at %s\n", peer.ID, peer.Address)
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer discoveryService.Close()
		fmt.Printf("Discovering local peers; advertising %s\n", advertiseAddress)
	}

	serveErrors := make(chan error, 1)
	retryDone := make(chan error, 1)
	go func() {
		retryDone <- router.Run(ctx, 5*time.Second, func(err error) {
			fmt.Fprintf(os.Stderr, "Retry queued messages: %v\n", err)
		})
	}()
	go func() {
		serveErrors <- n.ServeFrom(ctx, func(fromPeer string, incoming message.Message) error {
			if err := router.Handle(fromPeer, incoming); err != nil {
				fmt.Fprintf(os.Stderr, "Routing message %s from %s: %v\n", incoming.ID, fromPeer, err)
				return err
			}
			return nil
		})
	}()

	if discoveryService != nil {
		select {
		case err := <-serveErrors:
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		case err := <-retryDone:
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := <-serveErrors; err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		case <-discoveryService.Done():
			if err := discoveryService.Err(); err != nil {
				stop()
				<-serveErrors
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			<-serveErrors
		}
		return
	}

	select {
	case err := <-serveErrors:
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case err := <-retryDone:
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := <-serveErrors; err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if err := router.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runSendFile(args []string) {
	fs := flag.NewFlagSet("send-file", flag.ExitOnError)
	address := fs.String("address", "", "TCP address or BLE MAC address of the next hop")
	transportName := fs.String("transport", "tcp", "connection transport: tcp, wifi (TCP over Wi-Fi), or ble")
	source := fs.String("source", "node-a", "source node ID")
	destination := fs.String("destination", "", "destination node ID")
	path := fs.String("file", "", "file to send")
	encryptTo := fs.String("encrypt-to", "", "recipient X25519 public key PEM file")
	fs.Parse(args)
	if *destination == "" || *path == "" {
		fmt.Fprintln(os.Stderr, "--destination and --file are required")
		os.Exit(2)
	}
	network, err := transport.Select(*transportName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *address == "" {
		if network.Name() == "ble" {
			fmt.Fprintln(os.Stderr, "--address is required for BLE transport")
			os.Exit(2)
		}
		*address = "127.0.0.1:7000"
	}

	sender, err := filetransfer.NewSender(*path, *source, *destination)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer sender.Close()
	first, ok, err := sender.Next()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !ok {
		fmt.Fprintln(os.Stderr, "file transfer produced no chunks")
		os.Exit(1)
	}
	publicKey, err := loadRecipientPublicKey(*encryptTo)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if publicKey != nil {
		first.Payload, err = e2e.Encrypt(publicKey, first.Payload, e2e.Context{
			ID: first.ID, Source: first.Source, Destination: first.Destination,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	peer, ack, err := node.ConnectWithTransport(network, *address, *source, *destination, first.ID, first.Payload)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer peer.Close()
	fmt.Printf("Received handshake acknowledgement: %+v\n", ack)
	for {
		chunk, ok, err := sender.Next()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if !ok {
			break
		}
		if publicKey != nil {
			chunk.Payload, err = e2e.Encrypt(publicKey, chunk.Payload, e2e.Context{
				ID: chunk.ID, Source: chunk.Source, Destination: chunk.Destination,
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
		ack, err := peer.Send(chunk)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("Received acknowledgement: %+v\n", ack)
	}
	fmt.Println("File transfer sent.")
}

func runBLEScan(args []string) {
	fs := flag.NewFlagSet("scan", flag.ExitOnError)
	transportName := fs.String("transport", "ble", "peer discovery transport (ble)")
	timeout := fs.Duration("timeout", 10*time.Second, "how long to scan for BLE peers")
	fs.Parse(args)

	network, err := transport.Select(*transportName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ble, ok := network.(transport.BLE)
	if !ok {
		fmt.Fprintln(os.Stderr, "scan currently supports only the BLE transport")
		os.Exit(2)
	}
	peers, err := ble.Scan(*timeout)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if len(peers) == 0 {
		fmt.Println("No Blue-talk BLE peers found.")
		return
	}
	for _, peer := range peers {
		fmt.Printf("%s %s (RSSI %d dBm)\n", peer.Name, peer.Address, peer.RSSI)
	}
}

func runDial(args []string) {
	fs := flag.NewFlagSet("dial", flag.ExitOnError)
	address := fs.String("address", "", "TCP address or BLE MAC address to dial")
	transportName := fs.String("transport", "tcp", "connection transport: tcp, wifi (TCP over Wi-Fi), or ble")
	id := fs.String("id", "hello-1", "message ID")
	source := fs.String("source", "node-b", "source node ID")
	destination := fs.String("destination", "node-a", "destination node ID")
	payload := fs.String("payload", "Hello!", "message payload")
	count := fs.Int("count", 1, "number of messages to send on the persistent connection")
	encryptTo := fs.String("encrypt-to", "", "recipient X25519 public key PEM file")
	fs.Parse(args)
	if *count < 1 {
		fmt.Fprintln(os.Stderr, "--count must be at least 1")
		os.Exit(2)
	}
	network, err := transport.Select(*transportName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *address == "" {
		if network.Name() == "ble" {
			fmt.Fprintln(os.Stderr, "--address is required for BLE transport")
			os.Exit(2)
		}
		*address = "127.0.0.1:7000"
	}
	publicKey, err := loadRecipientPublicKey(*encryptTo)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	firstPayload := *payload
	if publicKey != nil {
		firstPayload, err = e2e.Encrypt(publicKey, firstPayload, e2e.Context{
			ID: *id, Source: *source, Destination: *destination,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	peer, ack, err := node.ConnectWithTransport(network, *address, *source, *destination, *id, firstPayload)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer peer.Close()
	fmt.Printf("Received handshake acknowledgement: %+v\n", ack)

	for i := 1; i < *count; i++ {
		msgID := fmt.Sprintf("%s-%d", *id, i+1)
		payload := *payload
		if publicKey != nil {
			payload, err = e2e.Encrypt(publicKey, payload, e2e.Context{
				ID: msgID, Source: *source, Destination: *destination,
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
		ack, err := peer.Send(message.Message{ID: msgID, Payload: payload})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("Received acknowledgement: %+v\n", ack)
	}
}

func runKeygen(args []string) {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	privatePath := fs.String("private-key", "", "output X25519 private key PEM file")
	publicPath := fs.String("public-key", "", "output X25519 public key PEM file (default: <private-key>.pub)")
	fs.Parse(args)
	if *privatePath == "" {
		fmt.Fprintln(os.Stderr, "--private-key is required")
		os.Exit(2)
	}
	if *publicPath == "" {
		*publicPath = *privatePath + ".pub"
	}
	privateAbs, err := filepath.Abs(*privatePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	publicAbs, err := filepath.Abs(*publicPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if strings.EqualFold(filepath.Clean(privateAbs), filepath.Clean(publicAbs)) {
		fmt.Fprintln(os.Stderr, "private and public key paths must be different")
		os.Exit(2)
	}
	privatePEM, publicPEM, err := e2e.GenerateKeys()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := writeNewFile(*privatePath, privatePEM, 0600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := writeNewFile(*publicPath, publicPEM, 0644); err != nil {
		_ = os.Remove(*privatePath)
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	publicKey, err := e2e.LoadPublicKey(publicPEM)
	if err != nil {
		_ = os.Remove(*privatePath)
		_ = os.Remove(*publicPath)
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Created private key: %s\n", *privatePath)
	fmt.Printf("Created public key: %s\n", *publicPath)
	fmt.Printf("Public key SHA-256 fingerprint: %s\n", e2e.Fingerprint(publicKey))
}

func runFingerprint(args []string) {
	fs := flag.NewFlagSet("fingerprint", flag.ExitOnError)
	publicPath := fs.String("public-key", "", "X25519 public key PEM file")
	fs.Parse(args)
	if *publicPath == "" {
		fmt.Fprintln(os.Stderr, "--public-key is required")
		os.Exit(2)
	}
	key, err := e2e.LoadPublicKeyFile(*publicPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Public key SHA-256 fingerprint: %s\n", e2e.Fingerprint(key))
}

func loadRecipientPublicKey(path string) (*ecdh.PublicKey, error) {
	if path == "" {
		return nil, nil
	}
	key, err := e2e.LoadPublicKeyFile(path)
	if err != nil {
		return nil, err
	}
	return key, nil
}

func writeNewFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("create key directory for %s: %w", path, err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("create key file %s: %w", path, err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return fmt.Errorf("write key file %s: %w", path, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return fmt.Errorf("sync key file %s: %w", path, err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("close key file %s: %w", path, err)
	}
	return nil
}

func flagValuesFromEnv(name string) ([]string, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return nil, nil
	}
	var values []string
	for _, entry := range strings.Split(value, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("%s contains an empty entry", name)
		}
		values = append(values, entry)
	}
	return values, nil
}
