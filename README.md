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
