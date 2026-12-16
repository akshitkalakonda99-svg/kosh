package shard

import (
	"sync"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

// Local is an in-process shard: a ledger State behind a mutex.
type Local struct {
	mu sync.Mutex
	st *ledger.State
}

func NewLocal() *Local { return &Local{st: ledger.New()} }

func (l *Local) Apply(c ledger.Command) (ledger.Result, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.Apply(c), nil
}

func (l *Local) Balance(a string) (int64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.st.Balance(a)
	return b, ok, nil
}

func (l *Local) Report() (ledger.Report, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.CheckInvariants()
}
