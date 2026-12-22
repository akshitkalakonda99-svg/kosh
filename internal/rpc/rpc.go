// Package rpc is the gRPC layer between processes: coordinator <-> shard
// replicas, and clients <-> coordinator.
//
// Messages are plain Go structs encoded as JSON by a custom gRPC codec
// ("kosh-json"), so the wire types are the same types the state machines use
// and no code generation is involved. The transport, deadlines, status codes
// and connection handling are ordinary gRPC.
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"

	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
)

const codecName = "kosh-json"

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return codecName }

func init() { encoding.RegisterCodec(jsonCodec{}) }

// method adapts a typed function to a gRPC unary handler.
func method[Req, Resp any](name string, f func(context.Context, *Req) (*Resp, error)) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(srv any, ctx context.Context, dec func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			var req Req
			if err := dec(&req); err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			if intercept == nil {
				return f(ctx, &req)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: name}
			return intercept(ctx, &req, info, func(ctx context.Context, r any) (any, error) {
				return f(ctx, r.(*Req))
			})
		},
	}
}

func register(s *grpc.Server, service string, ms ...grpc.MethodDesc) {
	s.RegisterService(&grpc.ServiceDesc{ServiceName: service, HandlerType: (*any)(nil), Methods: ms}, struct{}{})
}

// NewServer returns a gRPC server that speaks the kosh codec. Options (for
// example a metrics interceptor) are passed straight to gRPC.
func NewServer(opts ...grpc.ServerOption) *grpc.Server { return grpc.NewServer(opts...) }

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(codecName)),
	)
}

var leaderRe = regexp.MustCompile(`leader=(\S*)`)

// fail turns a replica error into the gRPC status clients understand.
func fail(err error) error {
	var nl replica.ErrNotLeader
	if errors.As(err, &nl) {
		return status.Error(codes.Unavailable, nl.Error())
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// leaderHint extracts "leader=<id>" from an Unavailable status.
func leaderHint(err error) string {
	if status.Code(err) != codes.Unavailable {
		return ""
	}
	if m := leaderRe.FindStringSubmatch(status.Convert(err).Message()); m != nil {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// replicaSet is a client's view of a Raft group: the gRPC address of every
// member (by id, in a fixed order) and which one last answered as leader.
type replicaSet struct {
	ids   []string
	conns map[string]*grpc.ClientConn
	last  int
}

func newReplicaSet(addrs map[string]string, ids []string) (*replicaSet, error) {
	rs := &replicaSet{ids: ids, conns: map[string]*grpc.ClientConn{}}
	for _, id := range ids {
		c, err := dial(addrs[id])
		if err != nil {
			return nil, err
		}
		rs.conns[id] = c
	}
	return rs, nil
}

func (rs *replicaSet) close() {
	for _, c := range rs.conns {
		c.Close()
	}
}

// call invokes method on the leader, following "not leader" hints and moving
// on to the next member on any other failure, until total elapses. An error
// return means the outcome is unknown: retry with the same idempotency key.
func (rs *replicaSet) call(ctx context.Context, method string, req, resp any, perTry, total time.Duration) error {
	deadline := time.Now().Add(total)
	idx := rs.last
	var lastErr error
	for {
		id := rs.ids[idx%len(rs.ids)]
		cctx, cancel := context.WithTimeout(ctx, perTry)
		err := rs.conns[id].Invoke(cctx, method, req, resp)
		cancel()
		if err == nil {
			rs.last = idx % len(rs.ids)
			return nil
		}
		lastErr = err
		if c := status.Code(err); c != codes.Unavailable && c != codes.DeadlineExceeded && c != codes.Canceled {
			return err // a real, non-retryable answer
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return lastErr
		}
		// Jump straight to the hinted leader. Without a usable hint (none, an
		// id we do not know, or the node we just asked) try the next member.
		next := slices.Index(rs.ids, leaderHint(err))
		if next < 0 || next == idx%len(rs.ids) {
			next = idx + 1
			time.Sleep(20 * time.Millisecond)
		}
		idx = next
	}
}

func jsonBytes(v any) ([]byte, error) { return json.Marshal(v) }
