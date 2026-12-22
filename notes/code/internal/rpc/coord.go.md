# `internal/rpc/coord.go`

The coordinator's server (runs in every `coordd`) and the client used by the CLI, load tool and tests.

## Lines 1–17

```go
package rpc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc"

	"github.com/akshitkalakonda99-svg/kosh/internal/coordlog"
	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)
```

Imports. `sync/atomic` gives lock-free safe variables.

## Lines 18–49

```go

const coordService = "kosh.Coord"

type TransferReq struct {
	Key    string `json:"key"`
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
}
type TransferResp struct {
	Code       ledger.Code `json:"code"`
	Committed  bool        `json:"committed"`
	CrossShard bool        `json:"cross_shard"`
}
type AccountReq struct {
	Key     string `json:"key"`
	Account string `json:"account"`
	Amount  int64  `json:"amount,omitempty"`
}
type CheckReq struct{}
type CheckResp struct {
	Report    shard.GlobalReport `json:"report"`
	Violation string             `json:"violation,omitempty"`
}
type StatusReq struct{}
type StatusResp struct {
	ID       string `json:"id"`
	Leader   string `json:"leader"`
	IsLeader bool   `json:"is_leader"`
	Active   bool   `json:"active"` // coordinator running here (leader, recovered, serving)
	Term     uint64 `json:"term"`
}
```

The request and response messages. Struct tags name the JSON fields.

## Lines 50–76

```go

// CoordServer is one coordinator replica. Only the Raft leader runs the 2PC
// Coordinator ("active"); the others forward clients to it via a hint.
//
// On taking leadership the node waits for its replicated log to catch up,
// rebuilds the coordinator's view from it and runs Recover, which finishes
// every transaction the previous leader left behind (presumed abort when no
// decision was logged). A background sweeper later resolves transactions that
// stall without anyone retrying them.
type CoordServer struct {
	Node   *replica.Node
	FSM    *coordlog.FSM
	Shards []shard.Applier
	// Hook is installed on every coordinator this node activates (crash tests).
	Hook func(step string) error
	// SweepIdle: transactions idle this long are resolved by the sweeper (default 3s).
	SweepIdle time.Duration

	active atomic.Pointer[activeCoord]
	stop   chan struct{}
	wg     sync.WaitGroup
}

type activeCoord struct {
	c    *shard.Coordinator
	term uint64
}
```

`CoordServer`: the Raft node and log, the shards, a test hook, the sweep age, and `active`: an atomic pointer to the running coordinator, nil on followers. `activeCoord` remembers the **term** (Raft's election number) in which it started. `stop` and `wg` shut down the background goroutine.

## Lines 77–87

```go

func (s *CoordServer) Register(g *grpc.Server) {
	register(g, coordService,
		method("Transfer", s.transfer),
		method("CreateAccount", s.create),
		method("Deposit", s.deposit),
		method("Balance", s.balance),
		method("Check", s.check),
		method("Status", s.status),
	)
}
```

Register the six methods.

## Lines 88–95

```go

func termOf(n *replica.Node) uint64 {
	var t uint64
	for _, c := range n.R.Stats()["term"] {
		t = t*10 + uint64(c-'0')
	}
	return t
}
```

`termOf` reads the term from the library's statistics, which are strings, and converts digit by digit (`'7' - '0'` = 7).

## Lines 96–110

```go

// Start launches the leadership watcher and the sweeper.
func (s *CoordServer) Start() {
	if s.SweepIdle == 0 {
		s.SweepIdle = 3 * time.Second
	}
	s.stop = make(chan struct{})
	s.wg.Add(1)
	go s.watch()
}

func (s *CoordServer) Stop() {
	close(s.stop)
	s.wg.Wait()
}
```

`Start` launches `watch` in a goroutine; `wg` counts it. `Stop` closes the channel (which wakes every receiver) and waits.

## Lines 111–136

```go

func (s *CoordServer) watch() {
	defer s.wg.Done()
	tick := time.NewTicker(40 * time.Millisecond)
	defer tick.Stop()
	lastSweep := time.Now()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
		}
		a := s.active.Load()
		leader := s.Node.R.State() == raft.Leader
		term := termOf(s.Node)
		switch {
		case a != nil && (!leader || a.term != term):
			s.active.Store(nil)
		case a == nil && leader:
			s.activate(term)
		case a != nil && time.Since(lastSweep) > time.Second:
			lastSweep = time.Now()
			a.c.RecoverIdle(s.SweepIdle)
		}
	}
}
```

`watch` ticks every 40 ms. Three cases: lost leadership or the term changed → drop the coordinator; became leader → activate; active and a second has passed → sweep stalled transactions. Comparing terms matters: losing and regaining leadership between two ticks means the in-memory view may be stale.

## Lines 137–152

```go

func (s *CoordServer) activate(term uint64) {
	dl := &coordlog.Log{Node: s.Node, FSM: s.FSM}
	c, err := shard.NewCoordinator(s.Shards, dl) // reads the log after confirming leadership
	if err != nil {
		return // try again on the next tick
	}
	c.Hook = s.Hook
	if _, err := c.Recover(); err != nil {
		return // shards unreachable for now; stay inactive and retry
	}
	if termOf(s.Node) != term || s.Node.R.State() != raft.Leader {
		return
	}
	s.active.Store(&activeCoord{c: c, term: term})
}
```

`activate` is **failover**: build a new coordinator from the replicated log, run `Recover`, check leadership did not change meanwhile, then publish it. If a shard is unreachable it stays inactive and retries. Limitation: that delays all traffic, not just traffic for that shard.

## Lines 153–162

```go

// Active reports whether this replica is the one running the coordinator.
func (s *CoordServer) Active() bool { return s.active.Load() != nil }

func (s *CoordServer) coord() (*shard.Coordinator, error) {
	if a := s.active.Load(); a != nil {
		return a.c, nil
	}
	return nil, fail(replica.ErrNotLeader{Leader: s.Node.LeaderID()})
}
```

`Active`, and `coord`: the guard every request uses. Not active → "not leader" with a hint.

## Lines 163–177

```go

func (s *CoordServer) transfer(_ context.Context, r *TransferReq) (*TransferResp, error) {
	if err := validTransfer(r); err != nil {
		return nil, err
	}
	c, err := s.coord()
	if err != nil {
		return nil, err
	}
	o, err := c.Transfer(r.Key, r.From, r.To, r.Amount)
	if err != nil {
		return nil, fail(err)
	}
	return &TransferResp{Code: o.Code, Committed: o.Committed, CrossShard: o.CrossShard}, nil
}
```

`transfer`: validate, find the coordinator, run the transfer. An error from it means unknown outcome.

## Lines 178–207

```go

func (s *CoordServer) create(_ context.Context, r *AccountReq) (*ledger.Result, error) {
	if err := validWrite(r.Key, r.Account); err != nil {
		return nil, err
	}
	c, err := s.coord()
	if err != nil {
		return nil, err
	}
	res, err := c.CreateAccount(r.Key, r.Account)
	if err != nil {
		return nil, fail(err)
	}
	return &res, nil
}

func (s *CoordServer) deposit(_ context.Context, r *AccountReq) (*ledger.Result, error) {
	if err := validDeposit(r); err != nil {
		return nil, err
	}
	c, err := s.coord()
	if err != nil {
		return nil, err
	}
	res, err := c.Deposit(r.Key, r.Account, r.Amount)
	if err != nil {
		return nil, fail(err)
	}
	return &res, nil
}
```

`create` and `deposit`: same three steps.

## Lines 208–222

```go

func (s *CoordServer) balance(_ context.Context, r *BalanceReq) (*BalanceResp, error) {
	if err := validID("account", r.Account); err != nil {
		return nil, err
	}
	c, err := s.coord()
	if err != nil {
		return nil, err
	}
	b, ok, err := c.Balance(r.Account)
	if err != nil {
		return nil, fail(err)
	}
	return &BalanceResp{Balance: b, Found: ok}, nil
}
```

`balance`: same, for a read.

## Lines 223–242

```go

func (s *CoordServer) check(_ context.Context, _ *CheckReq) (*CheckResp, error) {
	c, err := s.coord()
	if err != nil {
		return nil, err
	}
	g, err := c.CheckGlobal()
	out := &CheckResp{Report: g}
	if err != nil {
		out.Violation = err.Error()
	}
	return out, nil
}

func (s *CoordServer) status(_ context.Context, _ *StatusReq) (*StatusResp, error) {
	return &StatusResp{
		ID: s.Node.ID(), Leader: s.Node.LeaderID(), IsLeader: s.Node.IsLeader(),
		Active: s.active.Load() != nil, Term: termOf(s.Node),
	}, nil
}
```

`check` returns the global report plus any violation as text. `status` answers on any node, leader or not.

## Lines 243–259

```go

// CoordClient talks to a coordinator group, finding the leader on its own.
type CoordClient struct {
	mu       sync.Mutex
	rs       *replicaSet
	RetryFor time.Duration // per call, default 10s
}

func NewCoordClient(addrs map[string]string, ids []string) (*CoordClient, error) {
	rs, err := newReplicaSet(addrs, ids)
	if err != nil {
		return nil, err
	}
	return &CoordClient{rs: rs, RetryFor: 10 * time.Second}, nil
}

func (c *CoordClient) Close() { c.rs.close() }
```

The client: a replica set and a 10 s budget per call.

## Lines 260–272

```go

func (c *CoordClient) invoke(m string, req, resp any) error {
	c.mu.Lock()
	local := &replicaSet{ids: c.rs.ids, conns: c.rs.conns, last: c.rs.last}
	c.mu.Unlock()
	err := local.call(context.Background(), "/"+coordService+"/"+m, req, resp, 6*time.Second, c.RetryFor)
	if err == nil {
		c.mu.Lock()
		c.rs.last = local.last
		c.mu.Unlock()
	}
	return err
}
```

`invoke`: same copy-the-set pattern as the shard client, 6 s per attempt (longer than a shard call, because one coordinator call makes several shard calls).

## Lines 273–299

```go

// Transfer returns an error when the outcome is unknown; retry with the same key.
func (c *CoordClient) Transfer(key, from, to string, amount int64) (shard.Outcome, error) {
	var r TransferResp
	if err := c.invoke("Transfer", &TransferReq{Key: key, From: from, To: to, Amount: amount}, &r); err != nil {
		return shard.Outcome{}, err
	}
	return shard.Outcome{Code: r.Code, Committed: r.Committed, CrossShard: r.CrossShard}, nil
}

func (c *CoordClient) CreateAccount(key, account string) (ledger.Result, error) {
	var r ledger.Result
	err := c.invoke("CreateAccount", &AccountReq{Key: key, Account: account}, &r)
	return r, err
}

func (c *CoordClient) Deposit(key, account string, amount int64) (ledger.Result, error) {
	var r ledger.Result
	err := c.invoke("Deposit", &AccountReq{Key: key, Account: account, Amount: amount}, &r)
	return r, err
}

func (c *CoordClient) Balance(account string) (int64, bool, error) {
	var r BalanceResp
	err := c.invoke("Balance", &BalanceReq{Account: account}, &r)
	return r.Balance, r.Found, err
}
```

One method per operation. `Transfer` returns an error only when the outcome is unknown.

## Lines 300–312

```go

// Check runs the global invariant checker on the leader. A non-nil error is
// either "could not ask" or the violation itself (Violation text).
func (c *CoordClient) Check() (shard.GlobalReport, error) {
	var r CheckResp
	if err := c.invoke("Check", &CheckReq{}, &r); err != nil {
		return shard.GlobalReport{}, err
	}
	if r.Violation != "" {
		return r.Report, errors.New(r.Violation)
	}
	return r.Report, nil
}
```

`Check` turns a violation string back into an error.

## Lines 313–326

```go

// StatusOf asks one specific coordinator node (leader or not) how it sees things.
func StatusOf(addr string, timeout time.Duration) (StatusResp, error) {
	conn, err := dial(addr)
	if err != nil {
		return StatusResp{}, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var r StatusResp
	err = conn.Invoke(ctx, "/"+coordService+"/Status", &StatusReq{}, &r)
	return r, err
}
```

`StatusOf` dials one specific node and asks how it sees the cluster.
