# `internal/raftshard/group.go`

A whole three-node shard **inside one process**, talking over in-memory channels. This was Day 3, and it lets tests kill, partition and restart nodes in milliseconds. The real multi-process version is `internal/replica`.

## Lines 1–17

```go
package raftshard

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Imports. `hclog` is the logger the raft library expects; `raftboltdb` stores Raft's log in a BoltDB file. `raftboltdb "..."` gives the import a short alias.

## Lines 18–30

```go

// ErrNoLeader means no leader could commit the command before the deadline.
// The outcome is unknown (it may still commit), so callers retry with the same
// idempotency key; the ledger makes that safe.
var ErrNoLeader = errors.New("raftshard: no leader available")

// Config tunes a Group. The zero value gives test-friendly fast timeouts.
type Config struct {
	Dir               string        // data root; node i uses Dir/node-i (bolt log + snapshots)
	Replicas          int           // default 3
	SnapshotThreshold uint64        // log entries between snapshots; default raft's
	RetryFor          time.Duration // how long Apply/reads wait for a leader; default 5s
}
```

`ErrNoLeader`: nobody could commit in time, so the outcome is unknown. `Config` sets the data directory, replica count, snapshot frequency and how long to keep retrying. `time.Duration` is a length of time.

## Lines 31–50

```go

type node struct {
	id    raft.ServerID
	addr  raft.ServerAddress
	dir   string
	fsm   *fsm
	r     *raft.Raft
	trans *raft.InmemTransport
	store *raftboltdb.BoltStore
	up    bool
}

// Group is one shard's replica set. Safe for concurrent use. Implements
// shard.Applier.
type Group struct {
	cfg Config

	mu    sync.Mutex // guards nodes' lifecycle fields (r, trans, fsm, up)
	nodes []*node
}
```

`node` is one replica: id, address, directory, FSM, the raft instance, its transport, its log store, and whether it is running. `Group` is the set, with a mutex guarding start/stop.

## Lines 51–64

```go

// NewGroup starts a replica group in-process, connected by in-memory
// transports (swap for TCP transports when the nodes become separate
// processes), and bootstraps it.
func NewGroup(cfg Config) (*Group, error) {
	if cfg.Replicas == 0 {
		cfg.Replicas = 3
	}
	if cfg.RetryFor == 0 {
		cfg.RetryFor = 5 * time.Second
	}
	if cfg.Dir == "" {
		return nil, errors.New("raftshard: Config.Dir required")
	}
```

`NewGroup` fills in defaults: 3 replicas, 5 s retry. A directory is mandatory because Raft must persist.

## Lines 65–83

```go
	g := &Group{cfg: cfg}
	var servers []raft.Server
	for i := 0; i < cfg.Replicas; i++ {
		n := &node{
			id:   raft.ServerID(fmt.Sprintf("n%d", i)),
			addr: raft.ServerAddress(fmt.Sprintf("n%d@%s", i, filepath.Base(cfg.Dir))),
			dir:  filepath.Join(cfg.Dir, fmt.Sprintf("node-%d", i)),
		}
		g.nodes = append(g.nodes, n)
		servers = append(servers, raft.Server{ID: n.id, Address: n.addr})
	}
	for _, n := range g.nodes {
		if err := g.start(n, servers); err != nil {
			g.Close()
			return nil, err
		}
	}
	return g, nil
}
```

Build the node structs (`n0`, `n1`, `n2`) and the list of all members, then start each. `servers` is the initial cluster membership. On failure, close what already started.

## Lines 84–99

```go

// start (re)creates a node's raft instance from its on-disk state. Caller
// holds g.mu or has exclusive access.
func (g *Group) start(n *node, bootstrap []raft.Server) error {
	if err := os.MkdirAll(n.dir, 0o755); err != nil {
		return err
	}
	store, err := raftboltdb.NewBoltStore(filepath.Join(n.dir, "raft.db"))
	if err != nil {
		return err
	}
	snaps, err := raft.NewFileSnapshotStore(n.dir, 2, io.Discard)
	if err != nil {
		store.Close()
		return err
	}
```

`start` boots a node from its directory: create it, open the BoltDB log, and a file snapshot store keeping the last 2 snapshots (`io.Discard` throws away its log output). Close the store if a later step fails.

## Lines 100–106

```go
	_, trans := raft.NewInmemTransport(n.addr)
	for _, o := range g.nodes {
		if o != n && o.up {
			trans.Connect(o.addr, o.trans)
			o.trans.Connect(n.addr, trans)
		}
	}
```

An in-memory transport replaces the network. Connect it both ways to every running node.

## Lines 107–118

```go
	rc := raft.DefaultConfig()
	rc.LocalID = n.id
	rc.HeartbeatTimeout = 150 * time.Millisecond
	rc.ElectionTimeout = 150 * time.Millisecond
	rc.LeaderLeaseTimeout = 100 * time.Millisecond
	rc.CommitTimeout = 5 * time.Millisecond
	rc.Logger = hclog.NewNullLogger()
	if g.cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = g.cfg.SnapshotThreshold
		rc.SnapshotInterval = 50 * time.Millisecond
		rc.TrailingLogs = 8
	}
```

Raft settings. A follower that hears no **heartbeat** for about 150 ms starts an **election**. `LeaderLeaseTimeout` makes a leader that cannot reach a majority step down. `CommitTimeout` controls how quickly followers learn of commits. These are very short, for tests. If snapshots are wanted, check often and keep only 8 old log entries.

## Lines 119–124

```go
	f := newFSM()
	r, err := raft.NewRaft(rc, f, store, store, snaps, trans)
	if err != nil {
		store.Close()
		return err
	}
```

Create the Raft instance: config, FSM, log store, "stable" store (current term and vote; the same BoltDB), snapshot store, transport.

## Lines 125–138

```go
	if bootstrap != nil {
		has, err := raft.HasExistingState(store, store, snaps)
		if err != nil {
			return err
		}
		if !has {
			if err := r.BootstrapCluster(raft.Configuration{Servers: bootstrap}).Error(); err != nil {
				return err
			}
		}
	}
	n.fsm, n.r, n.trans, n.store, n.up = f, r, trans, store, true
	return nil
}
```

**Bootstrap** happens only for a brand-new node: it records the initial membership. A node with existing data must not bootstrap again. On restart `bootstrap` is nil. Finally save the handles and mark the node up.

## Lines 139–147

```go

// Close shuts every node down.
func (g *Group) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range g.nodes {
		g.stopLocked(i)
	}
}
```

`Close` stops all nodes.

## Lines 148–163

```go

func (g *Group) stopLocked(i int) {
	n := g.nodes[i]
	if !n.up {
		return
	}
	n.up = false
	n.r.Shutdown().Error()
	n.trans.DisconnectAll()
	for _, o := range g.nodes {
		if o != n && o.up {
			o.trans.Disconnect(n.addr)
		}
	}
	n.store.Close()
}
```

`stopLocked` simulates a crash: mark down, shut raft down, disconnect both directions, close the database. The files stay. "Locked" in the name means the caller already holds `mu`.

## Lines 164–183

```go

// Replicas is the number of nodes in the group.
func (g *Group) Replicas() int { return len(g.nodes) }

// Kill crashes node i (its disk survives). Idempotent.
func (g *Group) Kill(i int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopLocked(i)
}

// Restart boots node i again from its Raft log and snapshots.
func (g *Group) Restart(i int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.nodes[i].up {
		return nil
	}
	return g.start(g.nodes[i], nil)
}
```

`Kill` and `Restart` are the public crash and reboot. Restarting a running node does nothing.

## Lines 184–199

```go

// Isolate cuts node i off from every other node (a network partition).
func (g *Group) Isolate(i int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := g.nodes[i]
	if !n.up {
		return
	}
	for _, o := range g.nodes {
		if o != n && o.up {
			n.trans.Disconnect(o.addr)
			o.trans.Disconnect(n.addr)
		}
	}
}
```

`Isolate` creates a **network partition**: the node runs but cannot talk to anyone.

## Lines 200–215

```go

// Heal reconnects node i to every running node.
func (g *Group) Heal(i int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := g.nodes[i]
	if !n.up {
		return
	}
	for _, o := range g.nodes {
		if o != n && o.up {
			n.trans.Connect(o.addr, o.trans)
			o.trans.Connect(n.addr, n.trans)
		}
	}
}
```

`Heal` reconnects it.

## Lines 216–232

```go

// LeaderIndex returns the index of the node that currently believes it is
// leader, or -1.
func (g *Group) LeaderIndex() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leaderLocked()
}

func (g *Group) leaderLocked() int {
	for i, n := range g.nodes {
		if n.up && n.r.State() == raft.Leader {
			return i
		}
	}
	return -1
}
```

Find which node says it is leader. During a partition an old leader may briefly still think so; that is safe because it cannot commit without a majority.

## Lines 233–242

```go

// leader returns a snapshot of the current leader's handles.
func (g *Group) leader() (*raft.Raft, *fsm) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if i := g.leaderLocked(); i >= 0 {
		return g.nodes[i].r, g.nodes[i].fsm
	}
	return nil, nil
}
```

`leader` grabs the leader's raft and FSM under the lock and returns them, so the lock is not held during slow operations.

## Lines 243–261

```go

// retry runs fn against the current leader until it succeeds or RetryFor
// elapses. "Not leader", "leadership lost" and timeouts are all just retried
// on whoever leads next: redirect-to-leader happens here, in-process.
func (g *Group) retry(fn func(*raft.Raft, *fsm) error) error {
	deadline := time.Now().Add(g.cfg.RetryFor)
	for {
		if r, f := g.leader(); r != nil {
			err := fn(r, f)
			if err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return ErrNoLeader
		}
		time.Sleep(5 * time.Millisecond)
	}
}
```

`retry` loops: find a leader, run the function, stop on success or after the deadline; sleep 5 ms between tries. The function argument is a **closure**: code passed as a value.

## Lines 262–271

```go

// Apply proposes cmd to the leader and waits until it is committed and
// applied. An error means the outcome is unknown; retry with the same key.
// Retrying inside is safe for the same reason: the FSM dedups on Command.Key.
func (g *Group) Apply(cmd ledger.Command) (ledger.Result, error) {
	data, err := jsonMarshal(cmd)
	if err != nil {
		return ledger.Result{}, err
	}
	var res ledger.Result
```

`Apply` encodes the command to JSON.

## Lines 272–286

```go
	err = g.retry(func(r *raft.Raft, _ *fsm) error {
		fut := r.Apply(data, time.Second)
		// fut.Error() blocks until commit; a leader cut off from its quorum
		// can sit on it for a while, so bound the wait. Giving up here is
		// fine: the outcome is "unknown" and the retry carries the same key.
		done := make(chan error, 1)
		go func() { done <- fut.Error() }()
		select {
		case err := <-done:
			if err != nil {
				return err
			}
		case <-time.After(2 * time.Second):
			return errors.New("raftshard: commit timed out")
		}
```

`r.Apply` proposes it and returns a **future**, a handle for a result that arrives later. `fut.Error()` blocks until committed, so it runs in a goroutine that sends on channel `done`. `select` waits for whichever happens first: the result, or a 2-second timer. The channel has buffer 1 so the goroutine can finish even if nobody is listening.

## Lines 287–295

```go
		v, ok := fut.Response().(ledger.Result)
		if !ok {
			return fmt.Errorf("raftshard: unexpected fsm response %T", fut.Response())
		}
		res = v
		return nil
	})
	return res, err
}
```

`fut.Response()` is what `fsm.Apply` returned. `v, ok := x.(ledger.Result)` is a **type assertion**: check the value's type and extract it. Retrying after a timeout is safe only because the ledger deduplicates by key.

## Lines 296–310

```go

// readLeader runs a linearizable read: confirm leadership with a quorum, wait
// until everything committed so far is applied (Barrier), then read the FSM.
func (g *Group) readLeader(read func(*fsm)) error {
	return g.retry(func(r *raft.Raft, f *fsm) error {
		if err := r.VerifyLeader().Error(); err != nil {
			return err
		}
		if err := r.Barrier(time.Second).Error(); err != nil {
			return err
		}
		read(f)
		return nil
	})
}
```

A **linearizable read** (never stale). `VerifyLeader` confirms with a majority that we are still leader; `Barrier` waits until everything committed is applied; only then read. Without this, a deposed leader could answer with old balances.

## Lines 311–323

```go

func (g *Group) Balance(account string) (b int64, ok bool, err error) {
	err = g.readLeader(func(f *fsm) { b, ok = f.balance(account) })
	return
}

func (g *Group) Report() (rep ledger.Report, err error) {
	var rerr error
	if e := g.readLeader(func(f *fsm) { rep, rerr = f.report() }); e != nil {
		return rep, e
	}
	return rep, rerr
}
```

`Balance` and `Report` use that read. Together with `Apply`, `Group` now satisfies `shard.Applier`. In `Report`, `rerr` (invariant violation) is kept apart from `e` (could not read).

## Lines 324–336

```go

// ReplicaState returns node i's serialised ledger (for tests comparing
// replicas). Errors if the node is down.
func (g *Group) ReplicaState(i int) ([]byte, error) {
	g.mu.Lock()
	n := g.nodes[i]
	up, f := n.up, n.fsm
	g.mu.Unlock()
	if !up {
		return nil, fmt.Errorf("node %d is down", i)
	}
	return f.snapshotBytes()
}
```

For tests: the serialised state of one replica.

## Lines 337–366

```go

// WaitConverged waits until every running replica has applied the same log
// as the leader (same serialised state), or times out.
func (g *Group) WaitConverged(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if err := g.readLeader(func(*fsm) {}); err == nil {
			var ref []byte
			same := true
			for i := range g.nodes {
				b, err := g.ReplicaState(i)
				if err != nil {
					continue // down
				}
				if ref == nil {
					ref = b
				} else if string(ref) != string(b) {
					same = false
				}
			}
			if same {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return errors.New("raftshard: replicas did not converge")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
```

`WaitConverged` polls until every running replica has byte-identical state. `continue` skips stopped nodes. This works because snapshots are deterministic.
