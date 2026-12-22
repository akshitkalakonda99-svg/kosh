# `internal/shard/declog_test.go`

Regression test for a crash bug in `FileLog`.

## Lines 1–7

```go
package shard

import (
	"os"
	"path/filepath"
	"testing"
)
```

Package and imports. A `_test.go` file is compiled only by `go test`. It is in package `shard`, so it can use private names.

## Lines 8–18

```go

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
```

The comment describes the bug. `t.TempDir()` is a fresh directory removed after the test. The file is written with one good line and one half line.

## Lines 19–31

```go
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
```

Open the log (which repairs the tail), append a commit decision, read everything back, and require exactly the begin and the decision. `t.Fatalf` fails the test and stops it.
