# `internal/raftshard/fsm.go`

The adapter between Raft and the ledger. **Raft** keeps an identical, ordered log of commands on several machines, and counts a command as *committed* once a majority has stored it. What to *do* with a committed command is up to you: that is the **FSM** (finite state machine). Here the FSM is our ledger.

## Lines 1–7

```go
// Package raftshard replicates one shard's ledger with hashicorp/raft.
//
// A Group is three (or more) Nodes. Every write is a ledger.Command proposed
// to the leader, committed in the Raft log, then applied to each node's
// ledger.State by the FSM below. Group implements shard.Applier, so the 2PC
// coordinator drives a Raft group exactly as it drove an in-process ledger.
package raftshard
```

Package documentation: a Group is several nodes; writes go to the leader, are committed in the log, then applied on every node.

## Lines 8–17

```go

import (
	"encoding/json"
	"io"
	"sync"

	"github.com/hashicorp/raft"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Imports. `github.com/hashicorp/raft` is the Raft library (the consensus algorithm is *not* written by us; say so in interviews).

## Lines 18–27

```go

// fsm adapts ledger.State to raft.FSM. The ledger is deterministic, so every
// replica that applies the same log reaches the same state. The mutex only
// protects concurrent reads; raft itself calls Apply from a single goroutine.
type fsm struct {
	mu sync.Mutex
	st *ledger.State
}

func newFSM() *fsm { return &fsm{st: ledger.New()} }
```

`fsm` holds a ledger and a mutex. Raft calls `Apply` from one goroutine; the mutex is for readers (balance queries) running at the same time.

## Lines 28–39

```go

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
```

`Apply` satisfies `raft.FSM`. Raft calls it on **every replica** for each committed entry, in order. `l.Data` is the bytes we proposed; decode them into a `Command`. A bad entry is rejected the same way everywhere, so replicas stay identical. The return value (`any` = any type) is handed back to whoever proposed the entry, on the leader.

## Lines 40–49

```go

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.st.Snapshot() // serialised now, so later writes cannot leak in
	if err != nil {
		return nil, err
	}
	return snap(b), nil
}
```

`Snapshot`: Raft periodically asks for the whole state so it can discard old log entries. We serialise it immediately, under the lock, so later writes cannot sneak into the picture.

## Lines 50–65

```go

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
```

`Restore` is called when a node boots from a snapshot or receives one from the leader because it is far behind. Read all bytes, rebuild a ledger (which validates invariants), then swap it in under the lock.

## Lines 66–76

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
```

`snap` is a byte slice with the two methods of `raft.FSMSnapshot`. `Persist` writes it to disk through the `sink`; on failure it cancels so no partial snapshot is kept. `Release` has nothing to free.

## Lines 77–94

```go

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
```

Locked read helpers: balance, invariant report, and the serialised state (used to compare replicas in tests).
