# `internal/rpc/validate.go`

Input checks at the front door. Never trust what a client sends.

## Lines 1–15

```go
package rpc

import (
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Limits on what a client may send. Both strings are stored forever in Raft
// logs and snapshots, so they are bounded.
const (
	maxKeyLen     = 128
	maxAccountLen = 64
)
```

Imports and limits. These strings are stored permanently, so unbounded ones would let a client fill the disk.

## Lines 16–36

```go

// validID checks a client-supplied idempotency key or account id.
//
// "/" is reserved: the coordinator derives its own keys for the steps of a
// transaction as "<key>/prepare-debit" and so on. A client key containing "/"
// could collide with one of those and break another client's transfer.
func validID(what, v string) error {
	max := maxAccountLen
	if what == "idempotency key" {
		max = maxKeyLen
	}
	switch {
	case v == "":
		return status.Errorf(codes.InvalidArgument, "%s is required", what)
	case len(v) > max:
		return status.Errorf(codes.InvalidArgument, "%s is longer than %d bytes", what, max)
	case strings.Contains(v, "/"):
		return status.Errorf(codes.InvalidArgument, "%s must not contain %q", what, "/")
	}
	return nil
}
```

`validID`: non-empty, not too long, no `/`. The slash rule closes a real hole: the coordinator builds keys like `t1/prepare-debit`, so a client using that exact string as its own key would break transaction `t1`. The `switch` with no value is a chain of if/else.

## Lines 37–50

```go

func validWrite(key, account string) error {
	if err := validID("idempotency key", key); err != nil {
		return err
	}
	return validID("account", account)
}

func validDeposit(r *AccountReq) error {
	if r.Amount <= 0 {
		return status.Error(codes.InvalidArgument, "amount must be positive")
	}
	return validWrite(r.Key, r.Account)
}
```

A write needs a valid key and account; a deposit also needs a positive amount.

## Lines 51–63

```go

func validTransfer(r *TransferReq) error {
	if r.Amount <= 0 {
		return status.Error(codes.InvalidArgument, "amount must be positive")
	}
	if r.From == r.To {
		return status.Error(codes.InvalidArgument, "from and to must differ")
	}
	if err := validWrite(r.Key, r.From); err != nil {
		return err
	}
	return validID("account", r.To)
}
```

A transfer needs a positive amount, two different accounts, and a valid key and both ids.
