package rpc

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/raftshard"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
)

const shardService = "kosh.Shard"

type BalanceReq struct {
	Account string `json:"account"`
}
type BalanceResp struct {
	Balance int64 `json:"balance"`
	Found   bool  `json:"found"`
}
type ReportReq struct{}
type ReportResp struct {
	Report    ledger.Report `json:"report"`
	Violation string        `json:"violation,omitempty"`
}

// ShardServer exposes one shard replica. Writes and reads only succeed on
// the Raft leader; followers answer "not leader; leader=<id>".
type ShardServer struct {
	Node *replica.Node
	FSM  *raftshard.FSM
}

func (s *ShardServer) Register(g *grpc.Server) {
	register(g, shardService,
		method("Apply", s.apply),
		method("Balance", s.balance),
		method("Report", s.report),
	)
}

func (s *ShardServer) apply(_ context.Context, c *ledger.Command) (*ledger.Result, error) {
	data, err := jsonBytes(c)
	if err != nil {
		return nil, err
	}
	resp, err := s.Node.Propose(data, 2*time.Second)
	if err != nil {
		return nil, fail(err)
	}
	res, ok := resp.(ledger.Result)
	if !ok {
		return nil, fail(errors.New("unexpected fsm response"))
	}
	return &res, nil
}

func (s *ShardServer) balance(_ context.Context, r *BalanceReq) (*BalanceResp, error) {
	if err := s.Node.ConfirmLeader(2 * time.Second); err != nil {
		return nil, fail(err)
	}
	b, ok := s.FSM.Balance(r.Account)
	return &BalanceResp{Balance: b, Found: ok}, nil
}

func (s *ShardServer) report(_ context.Context, _ *ReportReq) (*ReportResp, error) {
	if err := s.Node.ConfirmLeader(2 * time.Second); err != nil {
		return nil, fail(err)
	}
	rep, err := s.FSM.Report()
	out := &ReportResp{Report: rep}
	if err != nil {
		out.Violation = err.Error()
	}
	return out, nil
}

// ShardClient implements shard.Applier against a remote Raft group.
type ShardClient struct {
	mu sync.Mutex // replicaSet remembers the leader; serialise that bookkeeping
	rs *replicaSet
	// RetryFor bounds how long one call hunts for a leader (default 5s).
	RetryFor time.Duration
}

// NewShardClient connects to the replicas in ids order; addrs maps id -> gRPC address.
func NewShardClient(addrs map[string]string, ids []string) (*ShardClient, error) {
	rs, err := newReplicaSet(addrs, ids)
	if err != nil {
		return nil, err
	}
	return &ShardClient{rs: rs, RetryFor: 5 * time.Second}, nil
}

func (c *ShardClient) Close() { c.rs.close() }

func (c *ShardClient) invoke(m string, req, resp any) error {
	c.mu.Lock()
	rs := c.rs
	start := rs.last
	c.mu.Unlock()
	// replicaSet.last is advisory; copy it so concurrent calls don't race.
	local := &replicaSet{ids: rs.ids, conns: rs.conns, last: start}
	err := local.call(context.Background(), "/"+shardService+"/"+m, req, resp, 2500*time.Millisecond, c.RetryFor)
	if err == nil {
		c.mu.Lock()
		rs.last = local.last
		c.mu.Unlock()
	}
	return err
}

func (c *ShardClient) Apply(cmd ledger.Command) (ledger.Result, error) {
	var res ledger.Result
	err := c.invoke("Apply", &cmd, &res)
	return res, err
}

func (c *ShardClient) Balance(account string) (int64, bool, error) {
	var r BalanceResp
	err := c.invoke("Balance", &BalanceReq{Account: account}, &r)
	return r.Balance, r.Found, err
}

func (c *ShardClient) Report() (ledger.Report, error) {
	var r ReportResp
	if err := c.invoke("Report", &ReportReq{}, &r); err != nil {
		return ledger.Report{}, err
	}
	if r.Violation != "" {
		return r.Report, errors.New(r.Violation)
	}
	return r.Report, nil
}
