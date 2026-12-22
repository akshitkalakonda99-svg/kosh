# `internal/coordlog/coordlog_test.go`

Tests for the replicated decision log's state machine, without running Raft: they call `Apply` directly with hand-made log records.

## Lines 1–12

```go
package coordlog

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"

	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)
```

Package (same as the code, so it can reach the unexported `snap` type) and imports.

## Lines 13–17

```go

func apply(f *FSM, e shard.Entry) bool {
	b, _ := json.Marshal(e)
	return f.Apply(&raft.Log{Data: b}).(bool)
}
```

`apply` helper: turn an entry into JSON, wrap it in a `raft.Log` as Raft would, call `Apply`, and convert the `any` result to `bool` with the type assertion `.(bool)`. The `_` ignores the marshal error, which cannot happen for this struct.

## Lines 18–43

```go

func TestFirstDecisionWinsAndOrderIsEnforced(t *testing.T) {
	f := NewFSM()
	if apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseDecision, Commit: true}) {
		t.Fatal("decision before begin must be refused")
	}
	if !apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseBegin, From: "a", To: "b", Amount: 5}) {
		t.Fatal("begin refused")
	}
	if apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseBegin, From: "a", To: "b", Amount: 99}) {
		t.Fatal("second begin must be ignored")
	}
	if apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseDone}) {
		t.Fatal("done before decision must be refused")
	}
	if !apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseDecision, Commit: false}) {
		t.Fatal("first decision refused")
	}
	if apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseDecision, Commit: true}) {
		t.Fatal("a later, opposite decision must lose")
	}
	es := f.Entries()
	if len(es) != 2 || es[1].Commit {
		t.Fatalf("log = %+v", es)
	}
}
```

The ordering rules, in one test: a decision before begin is refused; begin is accepted once; "done" needs a decision first; the **first** decision wins and a later opposite one is ignored. The last check reads the log: exactly two entries, and the decision is still "abort" (`es[1].Commit` is false). This rule is what makes two coordinators racing to decide safe.

## Lines 44–62

```go

func TestSnapshotRestoreRebuildsState(t *testing.T) {
	f := NewFSM()
	apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseBegin, Amount: 1})
	apply(f, shard.Entry{TxID: "t", Phase: shard.PhaseDecision, Commit: true})
	s, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	b := []byte(s.(snap))
	g := NewFSM()
	apply(g, shard.Entry{TxID: "junk", Phase: shard.PhaseBegin})
	if err := g.Restore(io.NopCloser(bytes.NewReader(b))); err != nil {
		t.Fatal(err)
	}
	if len(g.Entries()) != 2 || apply(g, shard.Entry{TxID: "t", Phase: shard.PhaseDecision, Commit: false}) {
		t.Fatalf("restored log wrong: %+v", g.Entries())
	}
}
```

Snapshot and restore. Take a snapshot, turn it back into bytes (`s.(snap)` asserts the concrete type), and restore into a second FSM that already holds junk, which must be discarded. The restored FSM has the two entries and still refuses a second decision.
