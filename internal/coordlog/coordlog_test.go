package coordlog

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"

	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)

func apply(f *FSM, e shard.Entry) bool {
	b, _ := json.Marshal(e)
	return f.Apply(&raft.Log{Data: b}).(bool)
}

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
