package shard

import (
	"os"
	"path/filepath"
	"testing"
)

// A crash mid-write leaves half a line with no newline. Entries appended after
// the restart must not be glued onto it and lost.
func TestFileLogSurvivesATornLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decisions.log")
	if err := os.WriteFile(path, []byte(`{"tx":"t1","phase":"begin"}`+"\n"+`{"tx":"t1","pha`), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := OpenFileLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Append(Entry{TxID: "t1", Phase: PhaseDecision, Commit: true}); err != nil {
		t.Fatal(err)
	}
	es, err := l.Entries()
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 2 || es[1].Phase != PhaseDecision || !es[1].Commit {
		t.Fatalf("acknowledged decision lost: %+v", es)
	}
}
