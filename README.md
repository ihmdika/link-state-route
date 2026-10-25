# Link State Router

Go implementation of `attach`, `start` with HELLO and LSDB synchronization,
and `neighbors`.
Requires Go 1.27.1 or newer; uses only the standard library.

## Run

From this directory, open two terminals:

```sh
go run ./cmd/router configs/router1.json
go run ./cmd/router configs/router2.json
```

On R1, enter `attach 127.0.0.1 50002 192.168.1.100 2`; answer `Y` on R2.
Run `start` on R1, then `neighbors` on both. Use `exit` to stop.

After HELLO succeeds, each router advertises its established links and exchanges
its link-state database with TWO_WAY peers. Newer advertisements propagate;
equal or older versions are ignored. `LSDB updated` lines show accepted versions.
Running `start` again resends the database without increasing its versions.

Config files define the real `process_ip`/`process_port` and logical
`simulated_ip`. Each router needs a unique endpoint and simulated IP.

## Build and test

```sh
go build -o bin/router ./cmd/router
go test ./...
```

The console owns router state; socket workers report through channels.
Each router has four link slots. Only `TWO_WAY` peers appear in `neighbors`.
Link weights must be nonnegative. Each own advertisement starts at version 0
with a zero-cost self-link, then advances when a new neighbor is established.
Socket operations time out after five seconds; Y/N decisions after one minute.
Failed exchanges release reservations or restore prior state. Run `start` on
one endpoint at a time; simultaneous attempts can require a retry.
