package main

import (
	"flag"
	"fmt"
	"os"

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
	fmt.Println("  blue-talk listen --address <host:port> --id <node-id>")
	fmt.Println("  blue-talk dial --address <host:port> --id <message-id> --source <node-id> --destination <node-id> [--payload <text>]")
}

func runListen(args []string) {
	fs := flag.NewFlagSet("listen", flag.ExitOnError)
	address := fs.String("address", "127.0.0.1:7000", "TCP address to listen on")
	id := fs.String("id", "node-a", "node ID")
	fs.Parse(args)

	n, err := node.Listen(*address, *id)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer n.Close()

	fmt.Printf("Listening on %s as %s\n", (*address), n.ID)
	incoming, ack, err := n.AcceptOne()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("Received: %+v\n", incoming)
	fmt.Printf("Sent acknowledgement: %+v\n", ack)
}

func runDial(args []string) {
	fs := flag.NewFlagSet("dial", flag.ExitOnError)
	address := fs.String("address", "127.0.0.1:7000", "TCP address to dial")
	id := fs.String("id", "hello-1", "message ID")
	source := fs.String("source", "node-b", "source node ID")
	destination := fs.String("destination", "node-a", "destination node ID")
	payload := fs.String("payload", "Hello!", "message payload")
	fs.Parse(args)

	ack, err := node.Dial(*address, *source, *destination, *id, *payload)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("Received acknowledgement: %+v\n", ack)
}
