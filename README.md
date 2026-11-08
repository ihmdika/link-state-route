# Link State Router

A TCP link-state router simulator written in Go using only the standard library. Each router runs as an independent process, exchanges `HELLO` handshakes and link-state advertisements (`LSAUPDATE`), computes weighted shortest paths with Dijkstra's algorithm, and forwards messages hop by hop.

Requires Go 1.27.1 or newer.

## Quick start

Start two routers in separate terminals using the sample configs in `configs/`:

```sh
go run ./cmd/router configs/router1.json
go run ./cmd/router configs/router2.json
```

On router 1, attach a link to router 2 and accept (`Y`) on router 2:

```text
attach 127.0.0.1 50002 192.168.1.100 2
start
neighbors
detect 192.168.1.100
send 192.168.1.100 hello router 2
```

Build a binary instead of using `go run`:

```sh
go build -o bin/router ./cmd/router
./bin/router configs/router1.json
```

## Configuration

Each JSON config sets the router's TCP listen address and simulated IP:

```json
{
  "process_ip": "127.0.0.1",
  "process_port": 50001,
  "simulated_ip": "192.168.1.1"
}
```

The configs in `configs/router1.json` through `configs/router7.json` use loopback ports `50001` through `50007`.

## Commands

| Command | Action |
| --- | --- |
| `attach <ip> <port> <sim_ip> <weight>` | Request a link; the peer answers `Y` or `N`. |
| `start` | Run `HELLO` handshakes on attached links and flood the LSDB. |
| `connect <ip> <port> <sim_ip> <weight>` | After `start` completes, attach a link and run `HELLO` automatically once accepted. |
| `update <slot> <weight>` | Update an established link's weight at both ends and flood the new LSA. |
| `disconnect <slot>` | Remove the link in local slot `0` to `3`, notify the peer, and flood the change. |
| `neighbors` | List established `TWO_WAY` neighbors. |
| `detect <sim_ip>` | Compute and print the lowest-cost path to `<sim_ip>`. |
| `send <sim_ip> <message>` | Forward `<message>` hop by hop along the lowest-cost path. |
| `stats` | Print sent and received packet totals by message type. |
| `quit` | Flood a final empty LSA, notify peers, and shut down cleanly. |
| `exit` | Stop immediately without notifying neighbors. |

## Project layout

A single console event loop owns link slots and the link-state database while socket goroutines communicate over channels. Message counters use a dedicated mutex.

- `cmd/router/`: CLI entrypoint.
- `internal/router/`: core router state, link negotiation, `HELLO` handshakes, LSDB flooding, Dijkstra shortest paths, message forwarding, peer-control updates, graceful quit, and packet stats.
- `configs/`: sample loopback router configs.

## Tests

```sh
go test -race ./...
```
