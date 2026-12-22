# `cmd/shardd/main.go`

The program that runs **one replica of one shard**. `package main` with `func main` makes an executable.

## Lines 1–22

```go
// shardd: one replica of one shard. Run three of them (same -raft-peers,
// different -id) to get a shard that survives the loss of any one process.
//
//	shardd -id n0 -dir data/s0-n0 -raft-bind :7000 -grpc-bind :8000 \
//	  -raft-peers n0=host0:7000,n1=host1:7000,n2=host2:7000
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/akshitkalakonda99-svg/kosh/internal/obs"
	"github.com/akshitkalakonda99-svg/kosh/internal/raftshard"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/rpc"
)
```

Usage comment and imports.

## Lines 23–33

```go

func main() {
	id := flag.String("id", "", "this replica's id (a key of -raft-peers)")
	dir := flag.String("dir", "", "data directory (raft log + snapshots); survives restarts")
	raftBind := flag.String("raft-bind", ":7000", "raft listen address")
	grpcBind := flag.String("grpc-bind", ":8000", "gRPC listen address")
	peers := flag.String("raft-peers", "", "id=host:port for every replica, including this one")
	dial := flag.String("raft-dial", "", "optional id=host:port overrides for dialing peers (fault-injection proxies)")
	snap := flag.Uint64("snapshot-threshold", 0, "log entries between snapshots (0 = raft default)")
	httpBind := flag.String("http-bind", "", "address for /healthz, /readyz and /metrics (empty = off)")
	flag.Parse()
```

Command-line flags. `flag.String(name, default, help)` returns a pointer that is filled in by `flag.Parse()`.

## Lines 34–51

```go

	pm, _, err := replica.ParsePeers(*peers)
	if err != nil {
		log.Fatal(err)
	}
	cfg := replica.Config{ID: *id, Bind: *raftBind, Peers: pm, Dir: *dir, SnapshotThreshold: *snap}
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
```

Parse the member list (`log.Fatal` prints and exits). If dial overrides were given, install a function that uses them and falls back to the normal address.

## Lines 52–61

```go
	f := raftshard.NewFSM()
	cfg.FSM = f
	node, err := replica.Open(cfg)
	if err != nil {
		log.Fatalf("open replica: %v", err)
	}
	lis, err := net.Listen("tcp", *grpcBind)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
```

Create the ledger FSM, open the Raft node, and listen for gRPC.

## Lines 62–71

```go
	metrics := obs.NewMetrics()
	g := rpc.NewServer(grpc.UnaryInterceptor(metrics.Intercept))
	(&rpc.ShardServer{Node: node, FSM: f}).Register(g)
	if *httpBind != "" {
		obs.Serve(*httpBind, metrics, node.LeaderID, map[string]func() float64{
			"kosh_raft_is_leader":     func() float64 { return obs.Bool(node.IsLeader()) },
			"kosh_raft_applied_index": func() float64 { return float64(node.R.AppliedIndex()) },
			"kosh_raft_last_index":    func() float64 { return float64(node.R.LastIndex()) },
		})
	}
```

Create the gRPC server with the metrics interceptor, register the shard service, and optionally serve health and metrics with three Raft gauges.

## Lines 72–83

```go
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		g.GracefulStop()
		node.Close()
	}()
	log.Printf("shardd %s: raft %s grpc %s dir %s", *id, *raftBind, *grpcBind, *dir)
	if err := g.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
```

A goroutine waits for Ctrl-C or `docker stop` (SIGINT/SIGTERM) and shuts down cleanly: finish in-flight calls, then stop Raft. `g.Serve` blocks for the life of the process.
