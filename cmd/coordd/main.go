// coordd: one replica of the transaction coordinator. The Raft leader runs
// the 2PC coordinator; its decision log is replicated to the other replicas,
// so if the leader dies another one finishes whatever it left half-done.
//
//	coordd -id c0 -dir data/c0 -raft-bind :7100 -grpc-bind :8100 \
//	  -raft-peers c0=h0:7100,c1=h1:7100,c2=h2:7100 \
//	  -shard n0=h0:8000,n1=h1:8000,n2=h2:8000 \
//	  -shard n0=h0:8001,n1=h1:8001,n2=h2:8001
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/akshitkalakonda99-svg/kosh/internal/coordlog"
	"github.com/akshitkalakonda99-svg/kosh/internal/obs"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/rpc"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ";") }
func (m *multi) Set(s string) error { *m = append(*m, s); return nil }

func main() {
	id := flag.String("id", "", "this replica's id (a key of -raft-peers)")
	dir := flag.String("dir", "", "data directory (raft log + snapshots)")
	raftBind := flag.String("raft-bind", ":7100", "raft listen address")
	grpcBind := flag.String("grpc-bind", ":8100", "gRPC listen address")
	peers := flag.String("raft-peers", "", "id=host:port for every coordinator replica, including this one")
	dial := flag.String("raft-dial", "", "optional id=host:port overrides for dialing peers (fault-injection proxies)")
	sweep := flag.Duration("sweep-idle", 3*time.Second, "resolve transactions with no progress for this long")
	crashDir := flag.String("crash-dir", "", "TEST ONLY: if a file <dir>/<step> exists when the coordinator reaches that step, delete it and die on the spot")
	httpBind := flag.String("http-bind", "", "address for /healthz, /readyz and /metrics (empty = off)")
	var shards multi
	flag.Var(&shards, "shard", "gRPC replicas of one shard as id=host:port,... (repeat once per shard, in shard order)")
	flag.Parse()

	pm, _, err := replica.ParsePeers(*peers)
	if err != nil {
		log.Fatal(err)
	}
	var appliers []shard.Applier
	for _, sp := range shards {
		am, ids, err := replica.ParsePeers(sp)
		if err != nil {
			log.Fatal(err)
		}
		c, err := rpc.NewShardClient(am, ids)
		if err != nil {
			log.Fatal(err)
		}
		appliers = append(appliers, c)
	}
	if len(appliers) == 0 {
		log.Fatal("need at least one -shard")
	}

	fsm := coordlog.NewFSM()
	cfg := replica.Config{ID: *id, Bind: *raftBind, Peers: pm, Dir: *dir, FSM: fsm, SnapshotThreshold: 256}
	if *dial != "" {
		dm, _, err := replica.ParsePeers(*dial)
		if err != nil {
			log.Fatal(err)
		}
		cfg.DialAddr = func(p string) string {
			if a, ok := dm[p]; ok {
				return a
			}
			return pm[p]
		}
	}
	node, err := replica.Open(cfg)
	if err != nil {
		log.Fatalf("open replica: %v", err)
	}
	cs := &rpc.CoordServer{Node: node, FSM: fsm, Shards: appliers, SweepIdle: *sweep}
	if *crashDir != "" {
		cs.Hook = func(step string) error {
			// Removing the marker is the one-shot guard: exactly one process
			// in the group wins the remove and dies.
			if os.Remove(filepath.Join(*crashDir, step)) == nil {
				os.Exit(137)
			}
			return nil
		}
	}
	cs.Start()
	lis, err := net.Listen("tcp", *grpcBind)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	metrics := obs.NewMetrics()
	g := rpc.NewServer(grpc.UnaryInterceptor(metrics.Intercept))
	cs.Register(g)
	if *httpBind != "" {
		obs.Serve(*httpBind, metrics, node.LeaderID, map[string]func() float64{
			"kosh_raft_is_leader":     func() float64 { return obs.Bool(node.IsLeader()) },
			"kosh_raft_applied_index": func() float64 { return float64(node.R.AppliedIndex()) },
			"kosh_raft_last_index":    func() float64 { return float64(node.R.LastIndex()) },
			"kosh_coordinator_active": func() float64 { return obs.Bool(cs.Active()) },
		})
	}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		cs.Stop()
		g.GracefulStop()
		node.Close()
	}()
	log.Printf("coordd %s: raft %s grpc %s dir %s", *id, *raftBind, *grpcBind, *dir)
	if err := g.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
