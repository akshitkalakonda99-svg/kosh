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

// Decision log: the coordinator's durable memory. The rule that makes 2PC
// safe is: write the commit/abort decision here (and fsync) BEFORE telling
// any shard. After a crash, Recover reads this log and finishes the job.

type Phase string

const (
	PhaseBegin    Phase = "begin"    // transaction exists; no decision yet (=> presumed abort on recovery)
	PhaseDecision Phase = "decision" // Commit true/false is final
	PhaseDone     Phase = "done"     // every shard acknowledged the decision
)

type Entry struct {
	TxID   string      `json:"tx"`
	Phase  Phase       `json:"phase"`
	From   string      `json:"from,omitempty"`
	To     string      `json:"to,omitempty"`
	Amount int64       `json:"amount,omitempty"`
	Commit bool        `json:"commit,omitempty"`
	Code   ledger.Code `json:"code,omitempty"` // why it aborted (the failing vote)
}

// DecisionLog is an append-only, durable log of Entries.
type DecisionLog interface {
	Append(Entry) error // must be durable when it returns nil
	Entries() ([]Entry, error)
}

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

// FileLog is a JSON-lines file, fsynced on every append.
type FileLog struct {
	mu   sync.Mutex
	path string
	f    *os.File
}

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
