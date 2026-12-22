# `cmd/ledgerd/main.go`

The Day 1 server: one ledger, no replication.

## Lines 1–14

```go
// ledgerd: single-node Kosh ledger service.
package main

import (
	"flag"
	"log"
	"net"

	"google.golang.org/grpc"

	ledgerv1 "github.com/akshitkalakonda99-svg/kosh/gen/ledger/v1"
	"github.com/akshitkalakonda99-svg/kosh/internal/server"
)

```

Package and imports. `ledgerv1` is an alias for the generated protobuf package.

## Lines 15–26

```go
func main() {
	addr := flag.String("addr", ":50052", "listen address")
	flag.Parse()
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	g := grpc.NewServer()
	ledgerv1.RegisterLedgerServer(g, server.New())
	log.Printf("ledgerd listening on %s", *addr)
	log.Fatal(g.Serve(lis))
}
```

Parse `-addr`, listen on TCP, create a gRPC server, register the ledger service, and serve forever. `log.Fatal` prints and exits if serving stops.
