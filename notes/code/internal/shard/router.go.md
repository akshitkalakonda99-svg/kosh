# `internal/shard/router.go`

Decides which shard owns an account, and defines what the coordinator needs from a shard.

## Lines 1–9

```go
// Package shard spreads accounts over several ledger shards and makes
// transfers that span two shards atomic with two-phase commit.
package shard

import (
	"hash/fnv"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Package documentation and imports. `hash/fnv` is a small, fast, non-cryptographic hash.

## Lines 10–21

```go

// Applier is one shard as the coordinator sees it. Today it is an in-process
// ledger; on Day 3 it becomes "propose to this shard's Raft group", on Day 5 a
// gRPC client. A non-nil error means "outcome unknown" (timeout, crash,
// partition): the caller must retry, which is safe because every command is
// idempotent by key.
type Applier interface {
	Apply(ledger.Command) (ledger.Result, error)
	Balance(account string) (int64, bool, error)
	// Report returns the shard's invariant report (error if violated).
	Report() (ledger.Report, error)
}
```

`Applier` is the contract for a shard: apply a command, read a balance, report invariants. The comment fixes the meaning of an error: **unknown outcome**, safe to retry because commands are idempotent. This one interface is why the same coordinator works with `Local`, a Raft group and a gRPC client.

## Lines 22–32

```go

// Router maps an account to a shard index by hash. The mapping is a pure
// function of (account, shard count), so every node agrees without talking.
type Router struct{ n int }

func NewRouter(n int) Router {
	if n < 1 {
		n = 1
	}
	return Router{n: n}
}
```

`Router` stores only the shard count. `NewRouter` forces it to at least 1 to avoid dividing by zero.

## Lines 33–40

```go

func (r Router) N() int { return r.n }

func (r Router) ShardOf(account string) int {
	h := fnv.New32a()
	h.Write([]byte(account))
	return int(h.Sum32() % uint32(r.n))
}
```

`ShardOf`: hash the account id to a 32-bit number and take the remainder by the shard count. Every process computes the same answer with no lookup table. The cost: changing the number of shards moves most accounts (consistent hashing would reduce this; Kosh does not do it).
