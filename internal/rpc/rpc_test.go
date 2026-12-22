package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// serve starts a fake node whose Status method is f.
func serve(t *testing.T, f func(context.Context, *StatusReq) (*StatusResp, error)) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := NewServer()
	register(g, "test.Node", method("Status", f))
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	return lis.Addr().String()
}

// A follower may name the leader by an id the client was not configured with
// (the client's ids are just labels). The client must still find the leader.
func TestUnknownLeaderHintStillTriesOtherMembers(t *testing.T) {
	follower := serve(t, func(context.Context, *StatusReq) (*StatusResp, error) {
		return nil, status.Error(codes.Unavailable, "not leader; leader=someone-else")
	})
	leader := serve(t, func(context.Context, *StatusReq) (*StatusResp, error) {
		return &StatusResp{ID: "the-leader"}, nil
	})
	rs, err := newReplicaSet(map[string]string{"a": follower, "b": leader}, []string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	defer rs.close()

	var resp StatusResp
	err = rs.call(context.Background(), "/test.Node/Status", &StatusReq{}, &resp, time.Second, 2*time.Second)
	if err != nil || resp.ID != "the-leader" {
		t.Fatalf("never reached the leader: %+v %v", resp, err)
	}
}
