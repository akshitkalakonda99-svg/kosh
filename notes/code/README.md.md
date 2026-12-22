# `README.md`

The project's front page, written in Markdown (`#` headings, `|` tables, triple backticks for code).

## Lines 1–9

````markdown
# Kosh

A UPI-style distributed payments ledger in Go. Accounts are split across
shards, each shard is replicated with Raft, and transfers between shards are
atomic through two-phase commit with a replicated coordinator.

It is a learning project: it has no authentication or TLS and is not meant to
hold real money.

````

Title, one-paragraph description, and the honest warning: a learning project, not safe for real money.

## Lines 10–35

````markdown
## Quick start

Needs Docker with Compose.

```bash
make demo        # start 9 containers, move money, kill nodes, verify balances
make bench       # load test against the running cluster (needs Go)
make down        # remove the cluster and its data
```

Using the command-line client:

```bash
docker compose up -d --build --wait
docker compose run --rm cli create alice
docker compose run --rm cli create bob
docker compose run --rm cli deposit alice 10000     # paise: ₹100.00
docker compose run --rm cli transfer alice bob 2500
docker compose run --rm cli balance alice
docker compose run --rm cli check                   # global money invariant
docker compose run --rm cli status                  # who leads the coordinator
```

Each coordinator also serves `/healthz`, `/readyz` and `/metrics` on
`localhost:9100` to `9102`.

````

Quick start: the make targets, the client commands, and the health and metrics ports. Amounts are in paise (10,000 paise = ₹100).

## Lines 36–46

````markdown
## Guarantees

- **Money is conserved:** balances + held + in transit = total deposited.
- **Retries are safe:** repeating a request with the same idempotency key
  applies it once. An error means "outcome unknown: retry with the same key".
- **Survives the loss of one replica** in every shard and in the coordinator.
- Money is `int64` paise, never a float.

See [DESIGN.md](DESIGN.md) for how this works and where it stops working.
`notes/` explains every file line by line; start at `notes/README.md`.

````

The guarantees. "Survives the loss of one replica" means one per group of three.

## Lines 47–63

````markdown
## Layout

| Path | What it is |
|---|---|
| `internal/ledger` | The deterministic state machine of one shard, including the 2PC participant |
| `internal/shard` | Routing, the 2PC coordinator, its decision log |
| `internal/raftshard` | A shard as an in-process Raft group |
| `internal/replica` | One Raft node over TCP |
| `internal/coordlog` | The decision log, replicated with Raft |
| `internal/rpc` | gRPC between processes, leader following, input validation |
| `internal/obs` | Health and metrics endpoints |
| `cmd/shardd`, `cmd/coordd` | The two server processes |
| `cmd/kosh`, `cmd/koshbench` | Command-line client, load generator |
| `e2e` | Tests that run real processes and break them |
| `proto`, `gen`, `internal/server`, `cmd/ledgerd` | The single-node gRPC service from Day 1 |
| `cmd/server`, `cmd/client`, `examples` | Day 1 Go and gRPC warm-up |

````

Where each part lives. "UPI-style" describes the problem shape; nothing here connects to UPI.

## Lines 64–72

````markdown
## Tests

Needs Go 1.26+.

```bash
go test -race ./...           # everything; the process tests take about 2 minutes
go test -race -short ./...    # skips the process tests
```

````

How to run tests.

## Lines 73–83

````markdown
## Build log

1. Deterministic ledger, idempotency keys, invariant checker, gRPC service.
2. Sharding and cross-shard two-phase commit.
3. Raft replication of each shard.
4. Replicated coordinator, separate processes, fault-injection tests.
5. Command-line client, input validation, health and metrics.
6. Docker Compose cluster, demo script, CI.
7. Load generator and design document.

Project rule: never edit a test just to make it pass, and always run `go test -race`.
````

What each day added, and the project's testing rule.
