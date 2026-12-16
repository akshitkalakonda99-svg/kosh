// Package shard spreads accounts over several ledger shards and makes
// transfers that span two shards atomic with two-phase commit.
package shard

import (
	"hash/fnv"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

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

// Router maps an account to a shard index by hash. The mapping is a pure
// function of (account, shard count), so every node agrees without talking.
type Router struct{ n int }

func NewRouter(n int) Router {
	if n < 1 {
		n = 1
	}
	return Router{n: n}
}

func (r Router) N() int { return r.n }

func (r Router) ShardOf(account string) int {
	h := fnv.New32a()
	h.Write([]byte(account))
	return int(h.Sum32() % uint32(r.n))
}
