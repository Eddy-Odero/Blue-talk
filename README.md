# Blue-talk

A decentralized, multi-hop mesh messaging and file-transfer network built in Go.

Blue-talk lets devices discover each other and exchange messages and files over
Bluetooth and local Wi-Fi, without requiring internet access or a central
server. Messages can hop across intermediate devices to reach a destination
that isn't directly reachable, similar in spirit to a mesh network.

## Core ideas

- **Nodes** — every device running Blue-talk is a node with its own identity
- **Discovery** — nodes find each other on the local network (later: Bluetooth/Wi-Fi Direct)
- **Multi-hop routing** — messages can travel through intermediate nodes to reach a destination
- **Store & forward** — nodes hold messages for peers that are temporarily unreachable
- **Fault tolerance** — if a node drops out, the network finds another route
- **End-to-end encryption** — intermediate nodes forward messages without reading their contents
- **Optional supernode** — an Ubuntu server can provide coordination, storage, and monitoring, but the network keeps working without it

## Status

Early development. Currently working through the foundational networking stages
with persistent TCP messaging and local UDP peer discovery. Bluetooth/Wi-Fi
transports are not implemented yet.

See `PROJECT_STRUCTURE.Rmd` for the full technical breakdown, stack, and
development roadmap.

## Requirements (current stage)

- Go (version TBD — will pin once the module is initialized)
- No external hardware required yet — development happens over local TCP/UDP

## Getting started

Start a listener in one terminal. It accepts multiple peers, advertises itself
over local UDP multicast, and stays running until you press Ctrl+C:

```bash
go run ./cmd/node listen --address 127.0.0.1:7000 --id node-a
```

Start a second listener on the same computer, using a different TCP port:

```bash
go run ./cmd/node listen --address 127.0.0.1:7001 --id node-b
```

Each listener should print a `Discovered peer` line for the other node within a
few seconds. To test messaging after discovery, connect to the displayed TCP
address:

```bash
go run ./cmd/node dial --address 127.0.0.1:7000 --id hello-1 --source node-b --destination node-a --payload "Hello!" --count 3
```

The listener prints each received message; the dialer prints an acknowledgement
for every message. `--count` defaults to `1`. For two computers on the same
LAN, bind the listener to `0.0.0.0:7000`; discovery advertises a local IPv4
address automatically. Use `--advertise <ip:port>` to override it when needed,
or `--no-discovery` to disable discovery. The peers must be on a LAN that
allows UDP multicast traffic on port `47777`.

## License

TBD
