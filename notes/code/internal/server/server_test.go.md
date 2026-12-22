# `internal/server/server_test.go`

End-to-end tests over gRPC without real networking.

## Lines 1–19

```go
package server_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	ledgerv1 "github.com/akshitkalakonda99-svg/kosh/gen/ledger/v1"
	"github.com/akshitkalakonda99-svg/kosh/internal/server"
)

```

`package server_test` (note `_test`) can only use exported names, like a real caller. `bufconn` is an in-memory network.

## Lines 20–34

```go
func start(t *testing.T) ledgerv1.LedgerClient {
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	ledgerv1.RegisterLedgerServer(g, server.New())
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return ledgerv1.NewLedgerClient(conn)
}
```

`start` creates server and client joined by `bufconn`; `t.Cleanup` tears them down after the test.

## Lines 35–68

```go

func TestEndToEnd(t *testing.T) {
	c, ctx := start(t), context.Background()
	for _, id := range []string{"alice", "bob"} {
		if _, err := c.CreateAccount(ctx, &ledgerv1.CreateAccountRequest{IdempotencyKey: "c-" + id, AccountId: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Deposit(ctx, &ledgerv1.DepositRequest{IdempotencyKey: "d1", AccountId: "alice", AmountPaise: 10_000}); err != nil {
		t.Fatal(err)
	}
	tr := &ledgerv1.TransferRequest{IdempotencyKey: "t1", FromAccount: "alice", ToAccount: "bob", AmountPaise: 4_000}
	for i := 0; i < 3; i++ { // client retries
		resp, err := c.Transfer(ctx, tr)
		if err != nil || resp.FromBalancePaise != 6_000 || resp.ToBalancePaise != 4_000 {
			t.Fatalf("attempt %d: %v %v", i, resp, err)
		}
	}
	b, _ := c.GetBalance(ctx, &ledgerv1.GetBalanceRequest{AccountId: "bob"})
	if b.BalancePaise != 4_000 {
		t.Fatalf("bob=%d", b.BalancePaise)
	}
	_, err := c.Transfer(ctx, &ledgerv1.TransferRequest{IdempotencyKey: "t2", FromAccount: "bob", ToAccount: "alice", AmountPaise: 999_999})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FailedPrecondition, got %v", err)
	}
	if _, err := c.GetBalance(ctx, &ledgerv1.GetBalanceRequest{AccountId: "nobody"}); status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
	inv, _ := c.CheckInvariants(ctx, &ledgerv1.CheckInvariantsRequest{})
	if !inv.Ok || inv.TotalPaise != 10_000 || inv.MintedPaise != 10_000 {
		t.Fatalf("%+v", inv)
	}
}
```

Create two accounts, deposit, send the same transfer three times (applied once), check an overdraft and a missing account give the right status codes, check the invariant.

## Lines 69–99

```go

func TestConcurrentClientsConserveMoney(t *testing.T) {
	c, ctx := start(t), context.Background()
	const n = 8
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("a%d", i)
		c.CreateAccount(ctx, &ledgerv1.CreateAccountRequest{IdempotencyKey: "c" + id, AccountId: id})
		c.Deposit(ctx, &ledgerv1.DepositRequest{IdempotencyKey: "d" + id, AccountId: id, AmountPaise: 100_000})
	}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				req := &ledgerv1.TransferRequest{
					IdempotencyKey: fmt.Sprintf("w%d-%d", w, i),
					FromAccount:    fmt.Sprintf("a%d", (w+i)%n), ToAccount: fmt.Sprintf("a%d", (w+i*3+1)%n),
					AmountPaise: int64(1 + (w*i)%5000),
				}
				c.Transfer(ctx, req)
				c.Transfer(ctx, req) // duplicate delivery
			}
		}(w)
	}
	wg.Wait()
	inv, err := c.CheckInvariants(ctx, &ledgerv1.CheckInvariantsRequest{})
	if err != nil || !inv.Ok || inv.TotalPaise != n*100_000 {
		t.Fatalf("%+v %v", inv, err)
	}
}
```

16 goroutines send 100 transfers each, every one twice. Total money must be unchanged. Errors are deliberately ignored: insufficient funds is fine; only conservation matters. Run with `-race` this also detects unsynchronised access.
