package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"Blue-talk/internal/discovery"
	"Blue-talk/internal/filetransfer"
	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
	"Blue-talk/internal/routing"
	"Blue-talk/internal/storage"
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
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  blue-talk listen --address <host:port> --id <node-id> [--advertise <ip:port>] [--no-discovery] [--peer <id=host:port>] [--route <destination=next-hop>] [--queue <file>]")
	fmt.Println("  blue-talk dial --address <host:port> --id <message-id> --source <node-id> --destination <node-id> [--payload <text>] [--count <n>]")
	fmt.Println("  blue-talk send-file --address <host:port> --source <node-id> --destination <node-id> --file <path>")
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
	address := fs.String("address", "127.0.0.1:7000", "TCP address to listen on")
	id := fs.String("id", "node-a", "node ID")
	advertise := fs.String("advertise", "", "TCP address to advertise to discovered peers")
	noDiscovery := fs.Bool("no-discovery", false, "disable UDP peer discovery")
	queueFile := fs.String("queue", "", "persistent offline message queue file (default per-node user config file)")
	filesDir := fs.String("files-dir", "received", "directory for completed incoming files")
	var peers peerFlags
	fs.Var(&peers, "peer", "configured neighbor in id=host:port format; repeat for multiple peers")
	var routes routeFlags
	fs.Var(&routes, "route", "next hop in destination=peer-id format; repeat for multiple routes")
	fs.Parse(args)

	n, err := node.Listen(*address, *id)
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
	router, err := routing.NewWithQueueAndHandler(n.ID, queue, func(incoming message.Message) error {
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
		peerID, peerAddress, err := routing.ParsePeer(peerSpec)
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Printf("Listening on %s as %s (Ctrl+C to stop)\n", n.Listener.Addr(), n.ID)

	var discoveryService *discovery.Service
	if !*noDiscovery {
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
	}
	if err := router.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runSendFile(args []string) {
	fs := flag.NewFlagSet("send-file", flag.ExitOnError)
	address := fs.String("address", "127.0.0.1:7000", "TCP address of the next hop")
	source := fs.String("source", "node-a", "source node ID")
	destination := fs.String("destination", "", "destination node ID")
	path := fs.String("file", "", "file to send")
	fs.Parse(args)
	if *destination == "" || *path == "" {
		fmt.Fprintln(os.Stderr, "--destination and --file are required")
		os.Exit(2)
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

	peer, ack, err := node.Connect(*address, *source, *destination, first.ID, first.Payload)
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
		ack, err := peer.Send(chunk)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("Received acknowledgement: %+v\n", ack)
	}
	fmt.Println("File transfer sent.")
}

func runDial(args []string) {
	fs := flag.NewFlagSet("dial", flag.ExitOnError)
	address := fs.String("address", "127.0.0.1:7000", "TCP address to dial")
	id := fs.String("id", "hello-1", "message ID")
	source := fs.String("source", "node-b", "source node ID")
	destination := fs.String("destination", "node-a", "destination node ID")
	payload := fs.String("payload", "Hello!", "message payload")
	count := fs.Int("count", 1, "number of messages to send on the persistent connection")
	fs.Parse(args)
	if *count < 1 {
		fmt.Fprintln(os.Stderr, "--count must be at least 1")
		os.Exit(2)
	}

	peer, ack, err := node.Connect(*address, *source, *destination, *id, *payload)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer peer.Close()
	fmt.Printf("Received handshake acknowledgement: %+v\n", ack)

	for i := 1; i < *count; i++ {
		msgID := fmt.Sprintf("%s-%d", *id, i+1)
		ack, err := peer.Send(message.Message{ID: msgID, Payload: *payload})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("Received acknowledgement: %+v\n", ack)
	}
}
