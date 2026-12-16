# Kosh

A UPI-style distributed payments ledger, built in Go. This is **Day 1**: Go basics and a gRPC hello-world.

## Layout

| Path | What it is |
|---|---|
| `proto/hello/v1/hello.proto` | The service "menu": what can be called and the message shapes |
| `gen/hello/v1/` | Go code **generated** from the .proto (don't edit by hand) |
| `cmd/server/` | gRPC server answering `SayHello` |
| `cmd/client/` | gRPC client that calls the server |
| `examples/basics/` | Small Go tour: structs, methods, errors, maps, money as `int64` paise |

## Run it

Needs Go 1.24+ (the go.mod may fetch a newer toolchain automatically).

```bash
go run ./examples/basics        # Go basics tour

go run ./cmd/server             # terminal 1: starts server on :50051
go run ./cmd/client Akshit      # terminal 2: prints "Hello, Akshit! Welcome to Kosh."

go test -race ./...             # tests, with the race detector
```

## Regenerating code (only if you edit the .proto)

Install `protoc`, then:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
make proto
```

## Project rules

Money is `int64` paise, never float. Every write carries an idempotency key. Never edit a test just to make it pass. Always run `go test -race`.

## Day 2: sharding and cross-shard transfers

- `internal/shard`: `Router` (fnv hash of account id → shard), `Coordinator` (routes writes, runs 2PC), `DecisionLog` (durable, fsynced JSON lines).
- Cross-shard transfer: log BEGIN → `PrepareDebit` (funds move to *held*) + `PrepareCredit` → log DECISION → `Commit`/`Abort` on both shards (debit first) → log DONE. Same-shard transfers stay a single ledger command.
- Every phase is a ledger command with its own idempotency key, so retries are safe. An abort that arrives before a prepare leaves a tombstone, so a delayed prepare cannot reserve funds afterwards.
- Recovery: `Coordinator.Recover()` aborts transactions with no decision and re-sends decisions that were never acknowledged.
- `Coordinator.CheckGlobal()` checks, at a consistent cut and with transactions in flight: per-shard invariants, balances + held + in-transit == minted, and that held/in-transit money is explained by unfinished transactions.
- The shard state machine is still deterministic (no clocks, I/O or goroutines), ready to be wrapped in Raft on Day 3.

## Running Kosh as separate processes (Day 4)

Each shard is three `shardd` replicas and the coordinator is three `coordd`
replicas, all talking Raft over TCP and gRPC. The coordinator's 2PC decision
log is replicated: only the Raft leader runs the coordinator, and a new
leader rebuilds its state from the log and finishes whatever the old one left
half-done (no decision logged means abort, a logged decision is re-sent).

```bash
go build -o bin/ ./cmd/shardd ./cmd/coordd
bin/shardd -id n0 -dir data/s0-n0 -raft-bind :7000 -grpc-bind :8000 \
  -raft-peers n0=127.0.0.1:7000,n1=127.0.0.1:7001,n2=127.0.0.1:7002   # likewise n1, n2
bin/coordd -id c0 -dir data/c0 -raft-bind :7100 -grpc-bind :8100 \
  -raft-peers c0=127.0.0.1:7100,c1=127.0.0.1:7101,c2=127.0.0.1:7102 \
  -shard n0=127.0.0.1:8000,n1=127.0.0.1:8001,n2=127.0.0.1:8002 \
  -shard ...                                                           # one -shard per shard
```

Clients use `rpc.NewCoordClient`, which finds the leader and retries with the
same idempotency key. A transfer error always means "outcome unknown, retry".

Process-level tests live in `e2e/` (they build the binaries and start real
processes; `go test -short ./...` skips them). They SIGKILL nodes, kill the
coordinator at every 2PC step, cut raft and coordinator-to-shard links through
TCP proxies, restart the whole cluster, and run a randomized fault storm,
then check that every balance matches the recorded outcomes and the global
invariant holds.
