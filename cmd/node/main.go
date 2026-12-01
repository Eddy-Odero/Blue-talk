package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"Blue-talk/internal/discovery"
	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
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
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  blue-talk listen --address <host:port> --id <node-id> [--advertise <ip:port>] [--no-discovery]")
	fmt.Println("  blue-talk dial --address <host:port> --id <message-id> --source <node-id> --destination <node-id> [--payload <text>] [--count <n>]")
}

func runListen(args []string) {
	fs := flag.NewFlagSet("listen", flag.ExitOnError)
	address := fs.String("address", "127.0.0.1:7000", "TCP address to listen on")
	id := fs.String("id", "node-a", "node ID")
	advertise := fs.String("advertise", "", "TCP address to advertise to discovered peers")
	noDiscovery := fs.Bool("no-discovery", false, "disable UDP peer discovery")
	fs.Parse(args)

	n, err := node.Listen(*address, *id)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer n.Close()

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
	go func() {
		serveErrors <- n.Serve(ctx, func(incoming message.Message) {
			fmt.Printf("Received: %+v\n", incoming)
		})
	}()

	if discoveryService != nil {
		select {
		case err := <-serveErrors:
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

	if err := <-serveErrors; err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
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
