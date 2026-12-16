// Package replica runs one member of a Raft group as a real network node:
// TCP transport, BoltDB log, file snapshots, static membership. Both shard
// replicas (cmd/shardd) and coordinator replicas (cmd/coordd) are built on it.
package replica

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// ErrNotLeader carries a hint about who the leader is (may be empty).
type ErrNotLeader struct{ Leader string }

func (e ErrNotLeader) Error() string { return "not leader; leader=" + e.Leader }

type Config struct {
	ID    string            // this node's id, a key of Peers
	Bind  string            // address to listen on for raft traffic
	Peers map[string]string // id -> raft address (the canonical, advertised one), including self
	// DialAddr optionally rewrites the address used to reach a peer. Tests use
	// it to route every link through a fault-injecting proxy. nil = Peers[id].
	DialAddr func(id string) string
	Dir      string // per-node data dir (raft.db + snapshots)
	FSM      raft.FSM

	// Timeouts. Zero values give the defaults below, tuned for a LAN/loopback.
	Heartbeat         time.Duration
	SnapshotThreshold uint64
	Logs              io.Writer // raft log output; nil discards
}

type Node struct {
	cfg   Config
	R     *raft.Raft
	store *raftboltdb.BoltStore
	trans *raft.NetworkTransport
}

type addrProvider struct{ f func(raft.ServerID) string }

func (a addrProvider) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	return raft.ServerAddress(a.f(id)), nil
}

// Open starts the node from its on-disk state. A brand-new node bootstraps
// with the full static membership; every member does this with the same
// configuration, which Raft allows.
func Open(cfg Config) (*Node, error) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 250 * time.Millisecond
	}
	self, ok := cfg.Peers[cfg.ID]
	if !ok {
		return nil, fmt.Errorf("replica: id %q not in peers", cfg.ID)
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	store, err := raftboltdb.NewBoltStore(filepath.Join(cfg.Dir, "raft.db"))
	if err != nil {
		return nil, err
	}
	snaps, err := raft.NewFileSnapshotStore(cfg.Dir, 2, io.Discard)
	if err != nil {
		store.Close()
		return nil, err
	}
	adv, err := net.ResolveTCPAddr("tcp", self)
	if err != nil {
		store.Close()
		return nil, err
	}
	logs := cfg.Logs
	if logs == nil {
		logs = io.Discard
	}
	tc := &raft.NetworkTransportConfig{
		Stream:  nil,
		MaxPool: 3,
		Timeout: 3 * time.Second,
		Logger:  hclog.New(&hclog.LoggerOptions{Output: io.Discard}),
	}
	stream := &tcpStream{bind: cfg.Bind, advertise: adv}
	if err := stream.listen(); err != nil {
		store.Close()
		return nil, err
	}
	tc.Stream = stream
	if cfg.DialAddr != nil {
		tc.ServerAddressProvider = addrProvider{func(id raft.ServerID) string { return cfg.DialAddr(string(id)) }}
	}
	trans := raft.NewNetworkTransportWithConfig(tc)

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.HeartbeatTimeout = cfg.Heartbeat
	rc.ElectionTimeout = cfg.Heartbeat
	rc.LeaderLeaseTimeout = cfg.Heartbeat / 2
	rc.CommitTimeout = 10 * time.Millisecond
	rc.Logger = hclog.New(&hclog.LoggerOptions{Output: logs, Level: hclog.Warn})
	if cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.SnapshotThreshold
		rc.SnapshotInterval = time.Second
		rc.TrailingLogs = 64
	}
	r, err := raft.NewRaft(rc, cfg.FSM, store, store, snaps, trans)
	if err != nil {
		trans.Close()
		store.Close()
		return nil, err
	}
	has, err := raft.HasExistingState(store, store, snaps)
	if err == nil && !has {
		var servers []raft.Server
		ids := make([]string, 0, len(cfg.Peers))
		for id := range cfg.Peers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			servers = append(servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(cfg.Peers[id])})
		}
		err = r.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
	}
	if err != nil {
		r.Shutdown().Error()
		trans.Close()
		store.Close()
		return nil, err
	}
	return &Node{cfg: cfg, R: r, store: store, trans: trans}, nil
}

// Close stops the node cleanly (a hard kill is also fine: the disk is the truth).
func (n *Node) Close() {
	n.R.Shutdown().Error()
	n.trans.Close()
	n.store.Close()
}

func (n *Node) ID() string { return n.cfg.ID }

func (n *Node) IsLeader() bool { return n.R.State() == raft.Leader }

// LeaderID returns the id of the leader this node knows of, or "".
func (n *Node) LeaderID() string {
	_, id := n.R.LeaderWithID()
	return string(id)
}

// Propose replicates data and returns the FSM's response once it is
// committed and applied. Errors mean "outcome unknown" unless it is
// ErrNotLeader (nothing was proposed).
func (n *Node) Propose(data []byte, timeout time.Duration) (any, error) {
	if !n.IsLeader() {
		return nil, ErrNotLeader{Leader: n.LeaderID()}
	}
	f := n.R.Apply(data, timeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		if err != nil {
			if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
				return nil, ErrNotLeader{Leader: n.LeaderID()}
			}
			return nil, err
		}
		return f.Response(), nil
	case <-time.After(timeout + time.Second):
		return nil, errors.New("replica: commit timed out")
	}
}

// ConfirmLeader makes sure this node is still leader (quorum round trip) and
// has applied everything committed before the call: after it returns nil the
// local FSM may be read linearizably.
func (n *Node) ConfirmLeader(timeout time.Duration) error {
	if !n.IsLeader() {
		return ErrNotLeader{Leader: n.LeaderID()}
	}
	if err := n.R.VerifyLeader().Error(); err != nil {
		return ErrNotLeader{Leader: n.LeaderID()}
	}
	return n.R.Barrier(timeout).Error()
}
