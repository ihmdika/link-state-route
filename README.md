# Link State Router

Go implementation of `attach`, dynamic `connect`, `update`, `disconnect`, `start` with HELLO and LSDB synchronization,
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
| `update <port> <weight>` | Change an established link's weight at both endpoints and advertise the change. Port is a local slot from 0 to 3. |
| `disconnect <port>` | Remove the link in local slot 0-3, notify the peer, and free both slots. |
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
finished HELLO successfully or have been disconnected. An empty START completes immediately. Failed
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

Use `update 0 12` to change the link in local slot 0 to weight 12. The peer
changes its Link and own advertisement before acknowledging; the initiating
router then changes its own Link and advertisement. Each changed endpoint
increments its own sequence once and floods all established neighbors. `detect`
and `send` use the new costs as advertisements converge. Zero is valid; equal
weights are acknowledged without another sequence increment.

Updates require an occupied, established, idle slot. While one is pending,
further local updates, incoming weight requests, and HELLO attempts on that link
are rejected; loss notifications still apply. Simultaneous opposite-end updates
can reject each other; retry after completion. An explicit rejection leaves the
initiator's weight unchanged. A lost reply reports an unconfirmed outcome: the
peer may have applied the weight. Retry the same command to reconcile both ends;
equal-weight retries do not duplicate revisions. There is no automatic retry.

Use `disconnect 0` to remove the link in local slot 0. The console immediately
withdraws its advertised edge, frees the slot, and floods remaining established
neighbors. A worker notifies the peer using the removed attachment's identity;
the peer removes its matching link and advertises its own revision. Slots can
then be reused by attach/connect. Disconnect also works during HELLO or an
update; delayed results and loss notifications cannot change a replacement link.

`Disconnected port ...` reports local cleanup; `Disconnect confirmed by ...`
reports the peer's acknowledgement. The worker retries once if the first
notification fails, with a five-second limit per attempt. Repeated loss requests
acknowledge an already-absent attachment without another LSA revision. If neither
attempt succeeds, `Peer cleanup unconfirmed ...` reports that remote cleanup is
unknown; local cleanup remains complete. This explicit notification does not
detect abrupt crashes or guarantee cleanup during permanent communication loss.

Use `quit` to cleanly withdraw the router from the network and terminate its process.
The quitting router clears its link slots and START requirements, revises its
own LSA to contain only its self-entry with sequence incremented, and announces
`Broadcasting final LSAUPDATE`. For each established neighbor, it delivers the
final LSAUPDATE with a `final` marker and waits for an explicit `CONTROL_RESPONSE`
from the peer's owner before sending `LINK_DOWN`. Acceptance follows packet and
adjacency validation, LSDB handling and flood scheduling; socket closure is not
confirmation. This orders final-departure LSA acceptance before adjacency withdrawal,
avoiding premature rejection under `canReceiveFrom`. Each neighbor updates its
LSDB, removes the incident link, revises its own LSA, and floods the revisions.
Quitting also releases pending or queued attach decisions with rejection.
Outgoing attaches are cancelled immediately using `LINK_DOWN` with their captured
identity. The peer rejects matching prompts and remembers the cancellation for
65 seconds (the attach decision/read window), rejecting delayed requests with
that token while allowing new attachments. Expired cancellations are pruned on
the next attach/cancellation event. The quitting owner drains outgoing attach results and any earlier disconnect
notifications until completion or its 15-second deadline; unfinished work is reported as
unconfirmed at that deadline. Closed stdin is disabled while cleanup proceeds.
After all neighbor notifications are acknowledged or bounded timeouts elapse (maximum two
attempts per neighbor), the router prints `Router shutting down.` and exits.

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
- `update.go`: update validation, local weight revisions, and worker-result handling.
- `disconnect.go`: disconnect validation and shared link withdrawal/slot cleanup.
- `quit.go`: quit validation, whole-router link withdrawal, final departure LSA, and ordered neighbor teardown.

The console owns links and the LSDB; socket workers report through channels.
Message counters have a separate mutex because workers record completed I/O.
Each router has four link slots. Only `TWO_WAY` peers appear in `neighbors`.
Link weights must be nonnegative. Each own advertisement starts at version 0
with a zero-cost self-link, then advances when advertised links change.
Socket operations time out after five seconds; Y/N decisions after one minute.
Failed attach/HELLO exchanges release reservations or restore prior state. Run `start` on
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
loss notifications acknowledge an already-absent attachment and do not increment it again.

`CONTROL_RESPONSE` echoes the request type and attachment, identifies the
responding router, and reports acceptance or rejection with an explicit boolean
`accepted` field. Missing, null, or non-boolean status leaves the outcome
unconfirmed. Acceptance means the
owner applied the change (or confirmed the named attachment is absent) and
scheduled any required flooding, not that the
whole network has converged. Socket I/O and both owner-channel waits are bounded
by five seconds. The outgoing worker also observes context cancellation and
returns the original request/attachment with its result. An unconfirmed outcome
after sending is reported as such; it does not prove the peer made no change.

Graceful `quit` orders final LSAUPDATE delivery before LINK_DOWN adjacency
notifications for each established peer. Weight updates require manual retry after failure;
disconnect and quit notifications retry once using the captured attachment identity.
There is no background heartbeat detection or guarantee during permanent communication loss.
