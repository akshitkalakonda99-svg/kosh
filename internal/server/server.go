// Package server exposes the ledger state machine over gRPC. A mutex
// serialises writes; on Day 3 that mutex is replaced by the Raft log.
package server

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/akshitkalakonda99-svg/kosh/gen/ledger/v1"
	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

type Server struct {
	ledgerv1.UnimplementedLedgerServer
	mu sync.RWMutex
	st *ledger.State
}

func New() *Server { return &Server{st: ledger.New()} }

func (s *Server) apply(c ledger.Command) (ledger.Result, error) {
	s.mu.Lock()
	r := s.st.Apply(c)
	s.mu.Unlock()
	return r, toStatus(r.Code)
}

func toStatus(c ledger.Code) error {
	switch c {
	case ledger.CodeOK:
		return nil
	case ledger.CodeInvalid:
		return status.Error(codes.InvalidArgument, c.String())
	case ledger.CodeNotFound:
		return status.Error(codes.NotFound, c.String())
	case ledger.CodeExists:
		return status.Error(codes.AlreadyExists, c.String())
	case ledger.CodeInsufficient:
		return status.Error(codes.FailedPrecondition, c.String())
	case ledger.CodeKeyReuse:
		return status.Error(codes.InvalidArgument, c.String())
	case ledger.CodeOverflow:
		return status.Error(codes.OutOfRange, c.String())
	}
	return status.Error(codes.Internal, c.String())
}

func (s *Server) CreateAccount(_ context.Context, req *ledgerv1.CreateAccountRequest) (*ledgerv1.CreateAccountResponse, error) {
	_, err := s.apply(ledger.Command{Key: req.GetIdempotencyKey(), Op: ledger.OpCreateAccount, From: req.GetAccountId()})
	if err != nil {
		return nil, err
	}
	return &ledgerv1.CreateAccountResponse{}, nil
}

func (s *Server) Deposit(_ context.Context, req *ledgerv1.DepositRequest) (*ledgerv1.DepositResponse, error) {
	r, err := s.apply(ledger.Command{Key: req.GetIdempotencyKey(), Op: ledger.OpDeposit, From: req.GetAccountId(), Amount: req.GetAmountPaise()})
	if err != nil {
		return nil, err
	}
	return &ledgerv1.DepositResponse{BalancePaise: r.Balance}, nil
}

func (s *Server) Transfer(_ context.Context, req *ledgerv1.TransferRequest) (*ledgerv1.TransferResponse, error) {
	r, err := s.apply(ledger.Command{Key: req.GetIdempotencyKey(), Op: ledger.OpTransfer, From: req.GetFromAccount(), To: req.GetToAccount(), Amount: req.GetAmountPaise()})
	if err != nil {
		return nil, err
	}
	return &ledgerv1.TransferResponse{FromBalancePaise: r.Balance, ToBalancePaise: r.ToBalance}, nil
}

func (s *Server) GetBalance(_ context.Context, req *ledgerv1.GetBalanceRequest) (*ledgerv1.GetBalanceResponse, error) {
	s.mu.RLock()
	b, ok := s.st.Balance(req.GetAccountId())
	s.mu.RUnlock()
	if !ok {
		return nil, status.Error(codes.NotFound, ledger.CodeNotFound.String())
	}
	return &ledgerv1.GetBalanceResponse{BalancePaise: b}, nil
}

func (s *Server) CheckInvariants(_ context.Context, _ *ledgerv1.CheckInvariantsRequest) (*ledgerv1.CheckInvariantsResponse, error) {
	s.mu.RLock()
	rep, err := s.st.CheckInvariants()
	s.mu.RUnlock()
	resp := &ledgerv1.CheckInvariantsResponse{Ok: err == nil, TotalPaise: rep.Total, MintedPaise: rep.Minted, Accounts: rep.Accounts}
	if err != nil {
		resp.Detail = err.Error()
	}
	return resp, nil
}
