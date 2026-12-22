# `internal/rpc/validate_test.go`

Tests for the input checks.

## Lines 1–9

```go
package rpc

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)
```

Package and imports.

## Lines 10–34

```go

func TestValidateTransfer(t *testing.T) {
	ok := TransferReq{Key: "k1", From: "alice", To: "bob", Amount: 1}
	if err := validTransfer(&ok); err != nil {
		t.Fatalf("valid request refused: %v", err)
	}
	bad := map[string]func(*TransferReq){
		"empty key":        func(r *TransferReq) { r.Key = "" },
		"reserved slash":   func(r *TransferReq) { r.Key = "t1/prepare-debit" },
		"long key":         func(r *TransferReq) { r.Key = strings.Repeat("k", maxKeyLen+1) },
		"empty from":       func(r *TransferReq) { r.From = "" },
		"long to":          func(r *TransferReq) { r.To = strings.Repeat("a", maxAccountLen+1) },
		"self transfer":    func(r *TransferReq) { r.To = r.From },
		"zero amount":      func(r *TransferReq) { r.Amount = 0 },
		"negative amount":  func(r *TransferReq) { r.Amount = -5 },
		"slash in account": func(r *TransferReq) { r.To = "a/b" },
	}
	for name, mutate := range bad {
		r := ok
		mutate(&r)
		if err := validTransfer(&r); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: got %v, want InvalidArgument", name, err)
		}
	}
}
```

**Table-driven test**, a common Go idiom: start from one valid request, and for each named case copy it, break one thing, and require `InvalidArgument`. `t.Errorf` records a failure and continues.

## Lines 35–43

```go

func TestValidateDeposit(t *testing.T) {
	if err := validDeposit(&AccountReq{Key: "k", Account: "a", Amount: 1}); err != nil {
		t.Fatal(err)
	}
	if err := validDeposit(&AccountReq{Key: "k", Account: "a"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("zero deposit: %v", err)
	}
}
```

A valid deposit passes; a zero deposit fails.
