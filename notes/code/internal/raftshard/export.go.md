# `internal/raftshard/export.go`

Makes the private `fsm` usable from the `shardd` program.

## Lines 1–5

```go
package raftshard

import (
	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Package and import.

## Lines 6–12

```go

// FSM is the replicated ledger state machine, exported so a standalone shard
// process (cmd/shardd) can run one replica over a real network transport.
// It implements raft.FSM.
type FSM struct{ *fsm }

func NewFSM() *FSM { return &FSM{newFSM()} }
```

`FSM` **embeds** `*fsm`: a field with no name, whose methods (`Apply`, `Snapshot`, `Restore`) become methods of `FSM` too. So `FSM` satisfies `raft.FSM` with no extra code.

## Lines 13–22

```go

// Balance reads a balance from this replica's local state. Callers wanting a
// linearizable read must first confirm leadership and apply a barrier.
func (f *FSM) Balance(account string) (int64, bool) { return f.fsm.balance(account) }

// Report runs the invariant checker on this replica's local state.
func (f *FSM) Report() (ledger.Report, error) { return f.fsm.report() }

// StateBytes is the serialised ledger, for comparing replicas.
func (f *FSM) StateBytes() ([]byte, error) { return f.fsm.snapshotBytes() }
```

Public wrappers for reading balance, report and state. They read local state only; the caller must first confirm leadership (see `replica.ConfirmLeader`).
