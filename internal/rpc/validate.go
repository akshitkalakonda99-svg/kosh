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
