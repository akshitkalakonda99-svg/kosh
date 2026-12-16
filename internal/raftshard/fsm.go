// Package raftshard replicates one shard's ledger with hashicorp/raft.
//
// A Group is three (or more) Nodes. Every write is a ledger.Command proposed
// to the leader, committed in the Raft log, then applied to each node's
// ledger.State by the FSM below. Group implements shard.Applier, so the 2PC
// coordinator drives a Raft group exactly as it drove an in-process ledger.
package raftshard

import (
	"encoding/json"
	"io"
	"sync"

	"github.com/hashicorp/raft"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

// fsm adapts ledger.State to raft.FSM. The ledger is deterministic, so every
// replica that applies the same log reaches the same state. The mutex only
// protects concurrent reads; raft itself calls Apply from a single goroutine.
type fsm struct {
	mu sync.Mutex
	st *ledger.State
}

func newFSM() *fsm { return &fsm{st: ledger.New()} }

// Apply decodes a committed log entry and runs it. A malformed entry is
// rejected identically on every replica (it never reaches the ledger).
func (f *fsm) Apply(l *raft.Log) any {
	var c ledger.Command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return ledger.Result{Code: ledger.CodeInvalid}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st.Apply(c)
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.st.Snapshot() // serialised now, so later writes cannot leak in
	if err != nil {
		return nil, err
	}
	return snap(b), nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	st, err := ledger.Restore(b)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.st = st
	f.mu.Unlock()
	return nil
}

type snap []byte

func (s snap) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}
func (snap) Release() {}

func (f *fsm) balance(a string) (int64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st.Balance(a)
}

func (f *fsm) report() (ledger.Report, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st.CheckInvariants()
}

func (f *fsm) snapshotBytes() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.st.Snapshot()
}
