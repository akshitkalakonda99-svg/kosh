# `cmd/kosh/main.go`

The **command-line client**: how a person uses the cluster.

## Lines 1–18

```go
// kosh: command-line client for a running cluster.
//
//	kosh -coord n0=localhost:8100,n1=localhost:8101,n2=localhost:8102 <command>
//
//	create   <account>
//	deposit  <account> <paise>
//	transfer <from> <to> <paise>
//	balance  <account>
//	check                        run the global money invariant
//	status                       show each coordinator replica
//
// Writes take an idempotency key (-key). Without one a random key is generated
// and printed; to retry after an "unknown" result, pass that same key again.
//
// Exit codes: 0 done, 1 refused (nothing changed), 2 unknown (retry with the
// same key), 64 bad usage.
package main

```

Usage text. The exit codes are the important design point: scripts can tell "refused" (nothing happened) from "unknown" (maybe it did).

## Lines 19–35

```go
import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/rpc"
)
```

Imports. `crypto/rand` gives unpredictable random bytes.

## Lines 36–48

```go

const (
	exitOK      = 0
	exitRefused = 1
	exitUnknown = 2
	exitUsage   = 64
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// args each command takes, besides its name.
var arity = map[string]int{"create": 1, "deposit": 2, "transfer": 3, "balance": 1, "check": 0, "status": 0}

```

Exit code constants. `main` only calls `run` and exits with its result, which lets tests call `run` directly. `arity` maps each command to its argument count.

## Lines 49–63

```go
func run(argv []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kosh", flag.ContinueOnError)
	fs.SetOutput(stderr)
	coord := fs.String("coord", "n0=localhost:8100,n1=localhost:8101,n2=localhost:8102", "coordinator replicas as id=host:port,...")
	key := fs.String("key", "", "idempotency key for a write (default: random)")
	timeout := fs.Duration("timeout", 10*time.Second, "give up after this long")
	if err := fs.Parse(argv); err != nil {
		return exitUsage
	}
	args := fs.Args()
	usage := func(msg string) int {
		fmt.Fprintln(stderr, "kosh:", msg)
		fmt.Fprintln(stderr, "usage: kosh [-coord ...] [-key k] create|deposit|transfer|balance|check|status [args]")
		return exitUsage
	}
```

A private `FlagSet` (not the global one, so tests can run `run` repeatedly) writing errors to `stderr`. Flags must come before the command. `usage` is a closure that prints help and returns 64.

## Lines 64–83

```go
	if len(args) == 0 {
		return usage("no command")
	}
	cmd, args := args[0], args[1:]
	n, known := arity[cmd]
	if !known {
		return usage("unknown command " + cmd)
	}
	if len(args) != n {
		return usage(fmt.Sprintf("%s takes %d arguments", cmd, n))
	}
	var amount int64
	if cmd == "deposit" || cmd == "transfer" {
		v, err := strconv.ParseInt(args[n-1], 10, 64)
		if err != nil || v <= 0 {
			return usage("amount must be a positive whole number of paise")
		}
		amount = v
	}

```

Check there is a command, that it is known, and has the right number of arguments. `args[0], args[1:]` splits the slice. For money, `ParseInt` accepts only whole numbers, so `12.50` is rejected.

## Lines 84–97

```go
	addrs, ids, err := replica.ParsePeers(*coord)
	if err != nil {
		return usage(err.Error())
	}
	if cmd == "status" {
		return printStatus(stdout, addrs, ids)
	}
	c, err := rpc.NewCoordClient(addrs, ids)
	if err != nil {
		return usage(err.Error())
	}
	defer c.Close()
	c.RetryFor = *timeout

```

Parse the coordinator list. `status` needs no client. Otherwise create one with the user's timeout; `defer c.Close()` closes connections on return.

## Lines 98–101

```go
	if *key == "" && (cmd == "create" || cmd == "deposit" || cmd == "transfer") {
		*key = newKey()
	}
	// failed reports an error from the cluster and picks the exit code.
```

Writes need a key; generate one if none was given.

## Lines 102–113

```go
	failed := func(err error) int {
		if status.Code(err) == codes.InvalidArgument {
			fmt.Fprintln(stderr, "refused:", status.Convert(err).Message())
			return exitRefused
		}
		fmt.Fprintf(stderr, "unknown outcome: %v\n", err)
		if *key != "" {
			fmt.Fprintf(stderr, "retry with: -key %s\n", *key)
		}
		return exitUnknown
	}
	// result prints the answer to create and deposit.
```

`failed`: `InvalidArgument` means the server refused (exit 1). Anything else is unknown (exit 2) and the key is printed so the retry can reuse it. Retrying with a *new* key could pay twice.

## Lines 114–125

```go
	result := func(r ledger.Result, err error) int {
		if err != nil {
			return failed(err)
		}
		if r.Code != ledger.CodeOK {
			fmt.Fprintf(stdout, "refused: %s (key %s)\n", r.Code, *key)
			return exitRefused
		}
		fmt.Fprintf(stdout, "ok: balance %d paise (key %s)\n", r.Balance, *key)
		return exitOK
	}

```

`result` prints the answer for create and deposit.

## Lines 126–145

```go
	switch cmd {
	case "create":
		return result(c.CreateAccount(*key, args[0]))
	case "deposit":
		return result(c.Deposit(*key, args[0], amount))
	case "transfer":
		o, err := c.Transfer(*key, args[0], args[1], amount)
		if err != nil {
			return failed(err)
		}
		if !o.Committed {
			fmt.Fprintf(stdout, "refused: %s (key %s)\n", o.Code, *key)
			return exitRefused
		}
		kind := "same shard"
		if o.CrossShard {
			kind = "cross shard, two-phase commit"
		}
		fmt.Fprintf(stdout, "committed: %s (key %s)\n", kind, *key)
	case "balance":
```

Dispatch. `transfer` reports whether it was same-shard or used 2PC.

## Lines 146–166

```go
		b, found, err := c.Balance(args[0])
		if err != nil {
			return failed(err)
		}
		if !found {
			fmt.Fprintln(stdout, "refused: no such account")
			return exitRefused
		}
		fmt.Fprintf(stdout, "%d paise\n", b)
	case "check":
		g, err := c.Check()
		if err != nil {
			fmt.Fprintln(stderr, "check failed:", err)
			return exitUnknown
		}
		fmt.Fprintf(stdout, "ok: balances %d + held %d + in transit %d = minted %d (%d shards, %d unfinished)\n",
			g.Balances, g.Held, g.InTransit, g.Minted, g.Shards, g.Unfinished)
	}
	return exitOK
}

```

`balance` distinguishes a missing account from zero; `check` prints the invariant equation.

## Lines 167–180

```go
func printStatus(w io.Writer, addrs map[string]string, ids []string) int {
	code := exitUnknown // becomes OK once any replica answers
	for _, id := range ids {
		s, err := rpc.StatusOf(addrs[id], time.Second)
		if err != nil {
			fmt.Fprintf(w, "%s %s: unreachable\n", id, addrs[id])
			continue
		}
		code = exitOK
		fmt.Fprintf(w, "%s %s: leader=%s term=%d active=%t\n", id, addrs[id], s.Leader, s.Term, s.Active)
	}
	return code
}

```

`printStatus` asks each coordinator separately; unreachable ones are shown, and the command succeeds if any answered.

## Lines 181–186

```go
// newKey returns 128 random bits in hex, so two clients never pick the same key.
func newKey() string {
	var b [16]byte
	rand.Read(b[:]) // never fails (Go 1.24+ crashes instead)
	return hex.EncodeToString(b[:])
}
```

`newKey`: 16 random bytes as 32 hex characters; collisions are practically impossible. `b[:]` turns an array into a slice.
