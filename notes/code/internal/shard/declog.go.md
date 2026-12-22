# `internal/shard/declog.go`

The **decision log**: what the coordinator must remember across a crash. This file defines the log's format, its interface, two simple implementations (memory and file, used by tests; the real servers use the Raft-backed one in `coordlog`), and how to rebuild state from it.

## Lines 1–12

```go
package shard

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Imports. `bufio` reads a file line by line; `os` opens files.

## Lines 13–17

```go

// Decision log: the coordinator's durable memory. The rule that makes 2PC
// safe is: write the commit/abort decision here (and fsync) BEFORE telling
// any shard. After a crash, Recover reads this log and finishes the job.

```

The golden rule of 2PC: record the decision durably **before** telling any shard. `fsync` asks the operating system to really put the bytes on disk instead of keeping them in a cache.

## Lines 18–25

```go
type Phase string

const (
	PhaseBegin    Phase = "begin"    // transaction exists; no decision yet (=> presumed abort on recovery)
	PhaseDecision Phase = "decision" // Commit true/false is final
	PhaseDone     Phase = "done"     // every shard acknowledged the decision
)

```

`Phase` is a string type with three values, one per stage of a transaction.

## Lines 26–34

```go
type Entry struct {
	TxID   string      `json:"tx"`
	Phase  Phase       `json:"phase"`
	From   string      `json:"from,omitempty"`
	To     string      `json:"to,omitempty"`
	Amount int64       `json:"amount,omitempty"`
	Commit bool        `json:"commit,omitempty"`
	Code   ledger.Code `json:"code,omitempty"` // why it aborted (the failing vote)
}
```

One line of the log. `BEGIN` carries from/to/amount; `DECISION` carries commit and the failure code.

## Lines 35–41

```go

// DecisionLog is an append-only, durable log of Entries.
type DecisionLog interface {
	Append(Entry) error // must be durable when it returns nil
	Entries() ([]Entry, error)
}

```

An **interface** lists methods. Any type with these two methods *is* a `DecisionLog`; Go does not require declaring it. `Append` must not return success until the entry is safe.

## Lines 42–61

```go
// MemLog is a non-durable log for tests (it survives a simulated coordinator
// crash because the test keeps the same MemLog).
type MemLog struct {
	mu sync.Mutex
	es []Entry
}

func (m *MemLog) Append(e Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.es = append(m.es, e)
	return nil
}

func (m *MemLog) Entries() ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Entry(nil), m.es...), nil
}

```

`MemLog` keeps entries in a slice behind a mutex. `append([]Entry(nil), m.es...)` returns a copy, so callers cannot modify the log. `...` spreads a slice into separate arguments.

## Lines 62–68

```go
// FileLog is a JSON-lines file, fsynced on every append.
type FileLog struct {
	mu   sync.Mutex
	path string
	f    *os.File
}

```

`FileLog`: a file with one JSON object per line.

## Lines 69–80

```go
func OpenFileLog(path string) (*FileLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := endTornLine(f); err != nil {
		f.Close()
		return nil, err
	}
	return &FileLog{path: path, f: f}, nil
}

```

Open the file: create it if missing, always write at the end (`O_APPEND`), allow reading. `0o644` is the Unix permission "owner read/write, others read". Then repair a torn tail.

## Lines 81–98

```go
// endTornLine terminates a half-written last line left by a crash, so that the
// next append starts on a line of its own.
func endTornLine(f *os.File) error {
	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return err
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, info.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	_, err = f.Write([]byte{'\n'}) // O_APPEND: always written at the end
	return err
}

```

`endTornLine`: if a crash left half a line with no newline, add one. Without it the next entry would be glued onto the broken text and both would be unreadable, losing an entry that had been acknowledged. `Stat` gives the size; `ReadAt` reads the last byte.

## Lines 99–111

```go
func (l *FileLog) Append(e Entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.f.Write(append(b, '\n')); err != nil {
		return err
	}
	return l.f.Sync()
}

```

Convert to JSON, then under the lock write the line and `Sync`. Only a successful sync returns nil.

## Lines 112–136

```go
// Entries reads the whole log. A torn final line (crash mid-write) is
// ignored: an entry that was not fully written was never acknowledged.
func (l *FileLog) Entries() ([]Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f, err := os.Open(l.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Entry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var e Entry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			continue
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

func (l *FileLog) Close() error { return l.f.Close() }

```

Read every line with a `Scanner` (buffer raised to 1 MiB for long lines). A line that does not parse is skipped: it can only be a torn write that was never acknowledged. `defer f.Close()` releases the handle. `Close` closes the append handle.

## Lines 137–147

```go
// txView folds the log into the latest known state per transaction.
type txView struct {
	Begin    Entry
	Decided  bool
	Commit   bool
	Code     ledger.Code
	Done     bool
	hasBegin bool
	touched  time.Time // coordinator-local: last time this tx made progress (not replicated)
}

```

`txView` is the summary of one transaction. `touched` is local bookkeeping for the sweeper and is not stored in the log.

## Lines 148–171

```go
func fold(es []Entry) (map[string]*txView, error) {
	m := map[string]*txView{}
	for _, e := range es {
		v := m[e.TxID]
		if v == nil {
			v = &txView{}
			m[e.TxID] = v
		}
		switch e.Phase {
		case PhaseBegin:
			if !v.hasBegin {
				v.Begin, v.hasBegin = e, true
			}
		case PhaseDecision:
			if v.Decided && v.Commit != e.Commit {
				return nil, fmt.Errorf("log corrupt: tx %q decided both ways", e.TxID)
			}
			v.Decided, v.Commit, v.Code = true, e.Commit, e.Code
		case PhaseDone:
			v.Done = true
		}
	}
	return m, nil
}
```

`fold` replays entries into views ("fold" = reduce a list into one value). A log containing both commit and abort for one transaction is corrupt, and starting from it would be dangerous, so it returns an error.
