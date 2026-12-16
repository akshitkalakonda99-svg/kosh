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
	_, trans := raft.NewInmemTransport(n.addr)
	for _, o := range g.nodes {
		if o != n && o.up {
			trans.Connect(o.addr, o.trans)
			o.trans.Connect(n.addr, trans)
		}
	}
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
	f := newFSM()
	r, err := raft.NewRaft(rc, f, store, store, snaps, trans)
	if err != nil {
		store.Close()
		return err
	}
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

// Close shuts every node down.
func (g *Group) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range g.nodes {
		g.stopLocked(i)
	}
}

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

// leader returns a snapshot of the current leader's handles.
func (g *Group) leader() (*raft.Raft, *fsm) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if i := g.leaderLocked(); i >= 0 {
		return g.nodes[i].r, g.nodes[i].fsm
	}
	return nil, nil
}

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

// Apply proposes cmd to the leader and waits until it is committed and
// applied. An error means the outcome is unknown; retry with the same key.
// Retrying inside is safe for the same reason: the FSM dedups on Command.Key.
func (g *Group) Apply(cmd ledger.Command) (ledger.Result, error) {
	data, err := jsonMarshal(cmd)
	if err != nil {
		return ledger.Result{}, err
	}
	var res ledger.Result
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
		v, ok := fut.Response().(ledger.Result)
		if !ok {
			return fmt.Errorf("raftshard: unexpected fsm response %T", fut.Response())
		}
		res = v
		return nil
	})
	return res, err
}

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
