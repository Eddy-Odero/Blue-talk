# Blue-talk

A decentralized, multi-hop mesh messaging and file-transfer network built in Go.

Blue-talk lets devices discover each other and exchange messages and files over
Bluetooth and local Wi-Fi, without requiring internet access or a central
server. Messages can hop across intermediate devices to reach a destination
that isn't directly reachable, similar in spirit to a mesh network.

## Core ideas

- **Nodes** — every device running Blue-talk is a node with its own identity
- **Discovery** — nodes announce themselves on the local network
- **Multi-hop routing** — nodes can relay messages to configured neighbors
- **Store & forward** — nodes hold messages for peers that are temporarily unreachable
- **Fault tolerance** — if a node drops out, the network finds another route
- **End-to-end encryption** — intermediate nodes forward messages without reading their contents
- **Optional supernode** — an Ubuntu server can provide coordination, storage, and monitoring, but the network keeps working without it

## Status

Stage 9: selectable TCP/Wi-Fi and Bluetooth Low Energy (BLE) transports use the
same routing, store-and-forward, file-transfer, and encryption features. BLE
transport is implemented for Windows and Linux, but BLE listeners require
adapter and driver support for peripheral advertising. Physical multi-device
BLE interoperability still needs testing on target hardware.

See `PROJECT_STRUCTURE.Rmd` for the full technical breakdown, stack, and
development roadmap.

## Requirements (current stage)

- Go 1.24.5 for local builds
- Docker Engine and Docker Compose plugin for the Ubuntu supernode deployment
- Wi-Fi/LAN IP for network tests; BLE adapters, including peripheral support
  for listener devices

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

### Multi-hop next-hop routing test

Start the destination node C in terminal 1:

```bash
go run ./cmd/node listen --address 127.0.0.1:7003 --id node-c --no-discovery
```

Start relay D in terminal 2 with a direct route to C:

```bash
go run ./cmd/node listen --address 127.0.0.1:7002 --id node-d --no-discovery --peer node-c=127.0.0.1:7003
```

Start node B in terminal 3 and configure node D as the next hop to C:

```bash
go run ./cmd/node listen --address 127.0.0.1:7001 --id node-b --no-discovery --peer node-d=127.0.0.1:7002 --route node-c=node-d
```

Send from node A through B and D to C in terminal 4:

```bash
go run ./cmd/node dial --address 127.0.0.1:7001 --id hello-c --source node-a --destination node-c --payload "Hello through node B!" --count 3
```

Node C should print all three messages with TTL decremented at each relay. Each
node forwards only to the route selected for the destination; direct neighbors
are used automatically, and non-direct destinations require a
`--route destination=next-hop` entry. If the configured next hop is offline,
the message is written to a durable per-node queue and retried every five
seconds. The default queue is under the user's config directory; set `--queue
<file>` to choose a specific queue file. Keep the same queue file when
restarting a node to resume pending deliveries. The sending peer is acknowledged
after the message is durably queued; a queued message is removed after its next
hop acknowledges it. Peer discovery does not automatically populate the routing
table yet. For a physical device test, replace loopback addresses with each
device's LAN IPv4 address and ensure TCP is reachable.

### Chunked file transfer

Use the same nodes and routes from the multi-hop test to transfer a file
through the relay to node C:

```bash
go run ./cmd/node send-file --address 127.0.0.1:7001 --source node-a --destination node-c --file ./example.bin
```

The receiver reassembles chunks, verifies the complete file's SHA-256 checksum,
and saves it under `received/` by default. Use `--files-dir <directory>` on
`listen` to select another output directory. Existing files are never
overwritten. Transfers support regular files up to 256 MiB; incomplete
transfers use temporary files and are discarded when the receiver exits.
Chunks travel through the configured next-hop routes and can be stored and
forwarded when a next hop is offline.

### End-to-end encryption

Generate a key pair on the destination node. The private key stays on that
device; the public key can be shared with senders:

```bash
go run ./cmd/node keygen --private-key ./keys/node-c.key
```

The command also writes `./keys/node-c.key.pub` and prints the public-key
fingerprint. The `keys/` directory is ignored by Git. Transfer the public key
through a trusted channel, then compare its fingerprint with the destination
owner using an independent channel:

```bash
go run ./cmd/node fingerprint --public-key ./keys/node-c.key.pub
```

Start the destination listener with its private key (combine this with its
normal peer and route flags as needed):

```bash
go run ./cmd/node listen --address 0.0.0.0:7003 --id node-c --no-discovery --private-key ./keys/node-c.key
```

Encrypt a text message to that public key:

```bash
go run ./cmd/node dial --address <NEXT_HOP_IP>:7001 --id secure-1 --source node-a --destination node-c --encrypt-to ./keys/node-c.key.pub --payload "This payload is encrypted end to end"
```

The `send-file` command also accepts `--encrypt-to ./keys/node-c.key.pub`;
each file chunk is encrypted before it enters the mesh. Relays route and
store the encrypted payload without decrypting it. Use recipient private keys
only on trusted devices and keep backups secure.

Encryption uses ephemeral X25519 key agreement, HKDF-SHA-256, and
AES-256-GCM. This is a learning-stage protocol, not a complete authenticated
identity system: the sender is not authenticated, and the recipient public key
must be verified out of band to prevent substitution. Message IDs, source,
destination, and TTL remain visible to relays. Because the recipient uses a
long-term private key, its compromise can expose previously recorded
ciphertexts. Do not treat this as a replacement for a reviewed secure
messaging protocol.

### Wi-Fi / LAN transport

The `wifi` transport uses the operating system's TCP/IP stack over the
selected network interface; it does not create a Wi-Fi Direct group or manage
radio connections. Put both devices on a reachable Wi-Fi/LAN, bind the
listener to `0.0.0.0`, and connect to its Wi-Fi IPv4 address:

```bash
go run ./cmd/node listen --transport wifi --address 0.0.0.0:7001 --id node-b --no-discovery
go run ./cmd/node dial --transport wifi --address <LISTENER_WIFI_IP>:7001 --id wifi-hello --source node-a --destination node-b --payload "Hello over Wi-Fi"
```

The same flag is available on `send-file` and the listener's configured
next-hop connections use the selected transport. The default `tcp` transport
is unchanged. LAN firewalls must permit the selected TCP port. `tcp` and
`wifi` currently use the same TCP transport adapter, which keeps protocol
handling centralized while distinguishing the expected network path in the
CLI.

### Bluetooth Low Energy (BLE) transport

The BLE transport uses a GATT service and exposes it as a byte stream to the
existing node protocol. Start a listener on one device; its BLE advertising
name defaults to the node ID and must be at most 8 printable ASCII characters:

```bash
go run ./cmd/node listen --transport ble --id node-a
```

On the other device, scan for Blue-talk peers and use the reported BLE address
to connect:

```bash
go run ./cmd/node scan --timeout 15s
go run ./cmd/node dial --transport ble --address <BLE_MAC> --id ble-hello --source node-b --destination node-a --payload "Hello over BLE"
```

The same `--transport ble` and BLE MAC address format work with `send-file`
and configured `--peer node-id=<BLE_MAC>` next hops. BLE links discover peers
through BLE advertisements, so UDP discovery is automatically disabled in BLE
listener mode. Scanning and connecting may require the operating system's
Bluetooth permissions; BLE addresses can rotate on some devices, so scan again
if a saved address no longer connects. BLE has much lower throughput than
Wi-Fi; GATT frames use the standard 20-byte ATT payload, of which 11 bytes
carry stream data after session framing. Docker Compose
configurations remain TCP/IP-based and do not pass through host BLE adapters.
Some adapters support scanning and central connections but not peripheral
advertising; in that case, `listen --transport ble` reports the platform error
instead of starting a listener.

### Stage 10: Docker supernode on Ubuntu

On an Ubuntu host with Docker Engine and the Docker Compose plugin installed,
clone the repository and check out the desired release/branch. Create a
`.env` file next to `docker-compose.yml`:

```dotenv
BLUETALK_NODE_ID=supernode
BLUETALK_PORT=7000
BLUETALK_PEERS=node-c=192.168.1.50:7003
BLUETALK_ROUTES=remote-node=node-c
```

`BLUETALK_PEERS` and `BLUETALK_ROUTES` are optional comma-separated lists
matching the CLI `--peer id=host:port` and `--route destination=next-hop`
formats. Addresses must be reachable from the Ubuntu host/container network.
The container disables multicast discovery and uses these configured links.
Start the service with:

```bash
docker compose up --build -d
docker compose logs -f supernode
```

The node listens on TCP port 7000 (or `BLUETALK_PORT`) and keeps its durable
queue and received files in the named `blue-talk-data` volume. Inspect or back
up that volume with standard Docker volume tools. Stop it with
`docker compose down`; the named volume remains. Use `docker compose down -v`
only when you intentionally want to permanently delete the stored queue and
received files. The image runs as a non-root user with a read-only root
filesystem and drops Linux capabilities.

This packages the existing Go node as a networked supernode; it does not add
centralized routing discovery or a database. Store-and-forward still depends
on configured routes and neighbors.

#### Isolated diamond topology test

The optional `docker-compose.diamond.yml` starts five nodes on five isolated
link networks. Only node A is published to the host on `127.0.0.1:7001`.
Start the topology:

```bash
docker compose -f docker-compose.diamond.yml up --build -d
docker compose -f docker-compose.diamond.yml logs -f d
```

In another terminal, send a message through A, B, and C to D:

```bash
go run ./cmd/node dial --address 127.0.0.1:7001 --id diamond-1 --source alice --destination D --payload "hello through the diamond"
```

D should log the delivered message. To verify store-and-forward, stop C and
send another message; B's route to D explicitly uses C, so B should queue it
rather than selecting E as an alternate. Start C again and allow the retry
worker (up to five seconds) to deliver the queued message:

```bash
docker compose -f docker-compose.diamond.yml stop c
go run ./cmd/node dial --address 127.0.0.1:7001 --id diamond-offline-1 --source alice --destination D --payload "queued while C is offline"
docker compose -f docker-compose.diamond.yml start c
docker compose -f docker-compose.diamond.yml logs -f d
```

Tear down the test while retaining its queues and received files with
`docker compose -f docker-compose.diamond.yml down`. Use `down -v` only when
you intend to remove the test volumes and their data.

## License

TBD
