# `internal/coordlog/coordlog.go`

The decision log, **replicated with Raft**. In Day 2 the log was a file on one machine, so losing that machine stranded transactions. Now three coordinator replicas each hold a copy.

## Lines 1–18

```go
// Package coordlog replicates the 2PC coordinator's decision log with Raft,
// so the coordinator survives the loss of the machine it runs on. The
// coordinator itself runs only on the current Raft leader; whoever takes over
// rebuilds its view from this log and finishes unfinished transactions.
package coordlog

import (
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)
```

Package documentation and imports.

## Lines 19–33

```go

// FSM is the replicated decision log. Apply is deterministic and enforces
// the protocol's rules itself, so every replica agrees even if two
// coordinators (a deposed leader and its successor) race:
//
//   - the first BEGIN of a transaction wins;
//   - the first DECISION wins (a later, conflicting one is ignored);
//   - DONE only counts after a decision.
type FSM struct {
	mu      sync.Mutex
	entries []shard.Entry
	begun   map[string]bool
	decided map[string]bool
	done    map[string]bool
}
```

`FSM` is the state machine for this Raft group: the list of accepted entries plus three sets (which transactions have begun, been decided, finished). It enforces the protocol itself, so even two coordinators that both think they are in charge cannot record conflicting verdicts.

## Lines 34–41

```go

func NewFSM() *FSM { return (&FSM{}).reset() }

func (f *FSM) reset() *FSM {
	f.entries = nil
	f.begun, f.decided, f.done = map[string]bool{}, map[string]bool{}, map[string]bool{}
	return f
}
```

`NewFSM` creates one and `reset` initialises the maps. Returning the receiver lets the two be chained.

## Lines 42–65

```go

func (f *FSM) accept(e shard.Entry) bool {
	switch e.Phase {
	case shard.PhaseBegin:
		if f.begun[e.TxID] {
			return false
		}
		f.begun[e.TxID] = true
	case shard.PhaseDecision:
		if !f.begun[e.TxID] || f.decided[e.TxID] {
			return false
		}
		f.decided[e.TxID] = true
	case shard.PhaseDone:
		if !f.decided[e.TxID] || f.done[e.TxID] {
			return false
		}
		f.done[e.TxID] = true
	default:
		return false
	}
	f.entries = append(f.entries, e)
	return true
}
```

`accept` is the rulebook. BEGIN: only the first. DECISION: only after BEGIN and only the first. DONE: only after a decision, once. Unknown phases are rejected. Accepted entries are appended; the boolean says which happened.

## Lines 66–75

```go

func (f *FSM) Apply(l *raft.Log) any {
	var e shard.Entry
	if err := json.Unmarshal(l.Data, &e); err != nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accept(e)
}
```

`Apply` runs on every replica for each committed entry; it decodes and calls `accept`. The boolean travels back to the proposer.

## Lines 76–81

```go

func (f *FSM) Entries() []shard.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shard.Entry(nil), f.entries...)
}
```

`Entries` returns a copy of the log.

## Lines 82–99

```go

type snap []byte

func (s snap) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}
func (snap) Release() {}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := json.Marshal(f.entries)
	return snap(b), err
}
```

Snapshot support: the whole entry list as JSON. Same `Persist`/`Release` pattern as the shard FSM.

## Lines 100–118

```go

func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	var es []shard.Entry
	if err := json.Unmarshal(b, &es); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reset()
	for _, e := range es {
		f.accept(e)
	}
	return nil
}
```

`Restore` rebuilds by replaying the saved entries through `accept`, so the three sets are recomputed with the same rules.

## Lines 119–125

```go

// Log is the leader-side shard.DecisionLog backed by Raft.
type Log struct {
	Node    *replica.Node
	FSM     *FSM
	Timeout time.Duration // per-append commit deadline; default 3s
}
```

`Log` implements `shard.DecisionLog` on top of Raft, so the coordinator code did not change when the storage did. That is the benefit of the interface.

## Lines 126–149

```go

// Append returns nil only once the entry is committed by a quorum (durable on
// a majority of disks). On error the entry may or may not have committed;
// callers retry, and the FSM ignores duplicates.
func (l *Log) Append(e shard.Entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	t := l.Timeout
	if t == 0 {
		t = 3 * time.Second
	}
	resp, err := l.Node.Propose(b, t)
	if err != nil {
		return err
	}
	if ok, _ := resp.(bool); !ok && e.Phase == shard.PhaseDecision && !l.FSM.sameDecision(e) {
		// The log already holds a different decision for this transaction
		// (another coordinator got there first). Ours must not be acted on.
		return ErrDecisionConflict
	}
	return nil
}
```

`Append`: encode, propose to the Raft group (default timeout 3 s), wait. Success means a **quorum** (2 of 3) has it on disk. `resp.(bool)` is what `FSM.Apply` returned. If our DECISION was ignored *and* the stored one differs, report a conflict so this coordinator does not act on its own verdict. If it was ignored because it matches, that is just a duplicate and fine.

## Lines 150–164

```go

// ErrDecisionConflict means the replicated log already holds the opposite
// decision for the transaction.
var ErrDecisionConflict = errors.New("coordlog: transaction already decided differently")

func (f *FSM) sameDecision(e shard.Entry) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, o := range f.entries {
		if o.TxID == e.TxID && o.Phase == shard.PhaseDecision {
			return o.Commit == e.Commit
		}
	}
	return false
}
```

The conflict error, and the lookup that compares our verdict with the stored one.

## Lines 165–173

```go

// Entries confirms leadership, waits for everything committed to be applied,
// then returns the log.
func (l *Log) Entries() ([]shard.Entry, error) {
	if err := l.Node.ConfirmLeader(3 * time.Second); err != nil {
		return nil, err
	}
	return l.FSM.Entries(), nil
}
```

`Entries`: first prove we are still the leader and are up to date, then read. A stale replica must never drive recovery from an old log.
