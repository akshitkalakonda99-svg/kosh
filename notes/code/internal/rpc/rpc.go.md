# `internal/rpc/rpc.go`

The network layer's foundations. **gRPC** is a framework for calling a function on another machine. Normally you write `.proto` files and generate code; here (between Kosh's own nodes) messages are Go structs sent as JSON, which avoids code generation.

## Lines 1–25

```go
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
```

Package documentation and imports: gRPC, its status codes, "insecure" credentials (no TLS), and the codec registry.

## Lines 26–35

```go
)

const codecName = "kosh-json"

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return codecName }

```

A **codec** converts messages to bytes and back. `jsonCodec` has the three methods gRPC requires. `init()` runs automatically when the package is loaded and registers it under the name `kosh-json`.

## Lines 36–55

```go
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
```

`method` builds one gRPC method from an ordinary typed function. `[Req, Resp any]` are **generics**: the same code works for any request and response types. The handler decodes the request (bad input → `InvalidArgument`), then calls the function, going through the **interceptor** (middleware, used for metrics) if one is installed. `r.(*Req)` asserts the interceptor passed back the same type.

## Lines 56–63

```go
}

func register(s *grpc.Server, service string, ms ...grpc.MethodDesc) {
	s.RegisterService(&grpc.ServiceDesc{ServiceName: service, HandlerType: (*any)(nil), Methods: ms}, struct{}{})
}

// NewServer returns a gRPC server that speaks the kosh codec. Options (for
// example a metrics interceptor) are passed straight to gRPC.
```

`register` declares a service (a named group of methods) by hand: what generated code would normally do. `ms ...grpc.MethodDesc` accepts any number of arguments. `NewServer` creates a server and passes options through.

## Lines 64–70

```go
func NewServer(opts ...grpc.ServerOption) *grpc.Server { return grpc.NewServer(opts...) }

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(codecName)),
	)
```

`dial` creates a client connection: no TLS, and ask for our codec. gRPC connects lazily, on first use.

## Lines 71–84

```go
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
```

`fail` converts internal errors into gRPC **status codes**. "Not leader" and anything unexplained become `Unavailable`, which clients treat as "try again". `errors.As` finds a specific error type even if wrapped. (The comment calls it `notLeader`; the function is named `fail`.)

## Lines 85–95

```go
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
```

`leaderHint` pulls `leader=n1` out of the error message using the regular expression from line 72.

## Lines 96–121

```go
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
```

`replicaSet` is the client side of one Raft group: all member ids, one connection each, and which answered last.

## Lines 122–146

```go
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
```

`call`: the leader-following retry loop. Start at the member that answered last. Try it with a per-attempt timeout (`context.WithTimeout`; `cancel` frees the timer). Success → remember it. An error other than unavailable / timeout / cancelled is a real answer (for example invalid input) and is returned immediately. Stop when the total deadline passes or the caller cancels.

## Lines 147–156

```go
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
```

Choose the next node. `leaderHint(err)` returns the id the follower named; `slices.Index` finds its position in our list, or -1. If there is no usable hint (empty, an id we don't know, or the very node we just asked), try the next one in order and pause 20 ms. A good hint is followed without sleeping.

This fixes a real bug: before, an unknown id made the loop ask the same follower again until the deadline. It happened because the CLI defaulted to ids `c0..c2` while the Compose cluster's Raft ids are `n0..n2`.

## Lines 157–158

```go

func jsonBytes(v any) ([]byte, error) { return json.Marshal(v) }
```

A small JSON helper.
