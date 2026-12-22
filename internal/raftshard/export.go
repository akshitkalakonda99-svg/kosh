package raftshard

import (
	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

// FSM is the replicated ledger state machine, exported so a standalone shard
// process (cmd/shardd) can run one replica over a real network transport.
// It implements raft.FSM.
type FSM struct{ *fsm }

func NewFSM() *FSM { return &FSM{newFSM()} }

// Balance reads a balance from this replica's local state. Callers wanting a
// linearizable read must first confirm leadership and apply a barrier.
func (f *FSM) Balance(account string) (int64, bool) { return f.fsm.balance(account) }

// Report runs the invariant checker on this replica's local state.
func (f *FSM) Report() (ledger.Report, error) { return f.fsm.report() }

// StateBytes is the serialised ledger, for comparing replicas.
func (f *FSM) StateBytes() ([]byte, error) { return f.fsm.snapshotBytes() }
