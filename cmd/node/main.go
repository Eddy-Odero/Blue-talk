package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"Blue-talk/internal/discovery"
	"Blue-talk/internal/message"
	"Blue-talk/internal/node"
	"Blue-talk/internal/routing"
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
	fmt.Println("  blue-talk listen --address <host:port> --id <node-id> [--advertise <ip:port>] [--no-discovery] [--peer <id=host:port>] [--route <destination=next-hop>]")
	fmt.Println("  blue-talk dial --address <host:port> --id <message-id> --source <node-id> --destination <node-id> [--payload <text>] [--count <n>]")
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

	router, err := routing.New(n.ID, func(incoming message.Message) {
		fmt.Printf("Received: %+v\n", incoming)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer router.Close()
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
	go func() {
		serveErrors <- n.ServeFrom(ctx, func(fromPeer string, incoming message.Message) {
			if err := router.Handle(fromPeer, incoming); err != nil {
				fmt.Fprintf(os.Stderr, "Routing message %s from %s: %v\n", incoming.ID, fromPeer, err)
			}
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
