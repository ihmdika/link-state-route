# Link State Router

Go implementation of `attach`, dynamic `connect`, `start` with HELLO and LSDB synchronization,
`neighbors`, weighted shortest paths with `detect`, message forwarding with `send`,
and message counters with `stats`.
Requires Go 1.27.1 or newer; uses only the standard library.

## Run

From this directory, open two terminals:

```sh
go run ./cmd/router configs/router1.json
go run ./cmd/router configs/router2.json
```

On R1, enter `attach 127.0.0.1 50002 192.168.1.100 2`; answer `Y` on R2.
Run `start` on R1, then `neighbors` on both. Use `exit` to stop.

| Command | Action |
| --- | --- |
| `attach <process_ip> <process_port> <simulated_ip> <weight>` | Request a link; answer `Y` or `N` on the receiving router. |
| `start` | Establish attached neighbors with HELLO and exchange the LSDB. |
| `connect <process_ip> <process_port> <simulated_ip> <weight>` | After local START completes, request a link and automatically run HELLO after acceptance. |
| `neighbors` | List established TWO_WAY neighbors. |
| `detect <simulated_ip>` | Print the lowest-cost path. |
| `send <simulated_ip> <message>` | Forward the message along the lowest-cost path. |
| `stats` | Print sent/received totals since startup. |
| `exit` | Stop this process. |

After HELLO succeeds, each router advertises its established links and exchanges
its link-state database with TWO_WAY peers. Newer advertisements propagate;
equal or older versions are ignored. `LSDB updated` lines show accepted versions.
Running `start` again resends the database without increasing its versions.

`START completed` means all links present when local START was requested have
finished HELLO successfully. An empty START completes immediately. Failed
handshakes keep initial START incomplete; run START again to retry. Incoming
HELLO alone does not count as local START. Completion remains recorded after it
is achieved; later attachments do not revoke it.

After completion, use `connect` with the same arguments as `attach`, and answer
Y on the receiving router. That router does not need to run START. Successful
HELLO updates both endpoints' own LSAs and floods the new topology. Ordinary
`attach` still requires a later START. Each pending request retains its own
connect intent, so overlapping requests do not turn ordinary attach into HELLO.
Rejected or failed attach requests release their reservations. If the subsequent
HELLO fails, the link returns to ATTACHED and can be retried with START; it is
not advertised as established. Local HELLO completion does not acknowledge
remote processing of FINAL; this retains the existing three-message protocol.

Run `detect 192.168.1.100` on R1 to print the lowest-cost path. Each hop shows
its link weight, for example `Path found: 192.168.1.1 -> (2) 192.168.1.100`.
Unknown or unreachable destinations print `Path not found`.

Use `send 192.168.1.100 Hi Router 2` to send a message along the current
shortest path. The destination prints the message. Intermediate routers print
only the original source, destination, and next hop. Internal/trailing message
spacing is preserved; whitespace separating the destination from the message is skipped.
Self-destinations are delivered locally. Messages have a hop budget to prevent
endless forwarding while routers disagree; TCP send errors are reported without
printing the payload. There is no delivery acknowledgement or automatic retry.

Run `stats` to print sent/received network-message totals since startup for
HELLO, LSAUPDATE, APP_MESSAGE, ATTACH_RESPONSE (the existing attach reply),
WEIGHT_UPDATE, LINK_DOWN, and CONTROL_RESPONSE.
Successful packet writes count as sent. Recognizable received packets count
even if later rejected or discarded as stale. Local self-delivery creates no
network messages, and reading stats does not reset the counters.

Config files define the real `process_ip`/`process_port` and logical
`simulated_ip`. Each router needs a unique endpoint and simulated IP.

## Build

```sh
go build -o bin/router ./cmd/router
./bin/router configs/router1.json
```

## Code layout

- `main.go`, `config.go`, `router.go`, `console.go`: startup, configuration,
  router state, and console commands.
- `attach.go`, `hello.go`: link requests and HELLO establishment.
- `lsdb.go`, `lsaupdate.go`: advertisements, sequence checks, and flooding.
- `path.go`, `app_message.go`: Dijkstra and application forwarding.
- `stats.go`: synchronized network-message counters.
- `peer_control.go`: bounded weight/loss request transport and owner-side handling.

The console owns links and the LSDB; socket workers report through channels.
Message counters have a separate mutex because workers record completed I/O.
Each router has four link slots. Only `TWO_WAY` peers appear in `neighbors`.
Link weights must be nonnegative. Each own advertisement starts at version 0
with a zero-cost self-link, then advances when a new neighbor is established.
Socket operations time out after five seconds; Y/N decisions after one minute.
Failed exchanges release reservations or restore prior state. Run `start` on
one endpoint at a time; simultaneous attempts can require a retry.

## Peer-control protocol

Each attach creates an `attachment_id`, shared through attach and HELLO and
stored by both endpoints. Use the same router build at both ends. Weight/loss
requests identify the sender's complete endpoint, the receiver's simulated IP,
and that attachment; they do not assume the same local slot number at both ends.
Old-attachment HELLO events, results, and control requests cannot affect a
replacement link to the same endpoint.

`WEIGHT_UPDATE` requires an explicit nonnegative `weight`. `LINK_DOWN` has no
weight. Weight updates require an established, idle matching link. Loss
notifications also apply while that attachment is completing HELLO: the owner
removes the link, withdraws any published entry, and schedules flooding when the
LSA changes. An unpublished handshake is removed without an artificial LSA
revision. Late handshake results cannot recreate the removed attachment. Repeated equal weights do not increment the own sequence; repeated
loss notifications are rejected after removal and do not increment it again.

`CONTROL_RESPONSE` echoes the request type and attachment, identifies the
responding router, and reports acceptance or rejection with an explicit boolean
`accepted` field. Missing, null, or non-boolean status leaves the outcome
unconfirmed. Acceptance means the
owner applied the change and scheduled any required flooding, not that the
whole network has converged. Socket I/O and both owner-channel waits are bounded
by five seconds. The outgoing worker also observes context cancellation and
returns the original request/attachment with its result. An unconfirmed outcome
after sending is reported as such; it does not prove the peer made no change.

This is protocol support only: `update`, `disconnect`, and graceful `quit` CLI
commands are not implemented yet. Their handlers must initiate the worker and
complete the sender's own state changes. There are no automatic control retries,
heartbeat detection, or final-LSA departure ordering in this milestone.
