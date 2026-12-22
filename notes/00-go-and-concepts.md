# From zero: Go and the ideas behind Kosh

## Part 1: just enough Go

```go
package ledger              // every file belongs to a package (a folder)
import "fmt"                // use another package

var x int = 3               // a variable
y := 4                      // declare and assign; the type is inferred
const limit = 64            // never changes

func add(a, b int64) int64 { return a + b }
func get() (int, error)     // functions can return several values
```

**Capital letter = public.** `Apply` is visible outside its package; `apply` is not.

**Errors are values.** No exceptions. You will see this constantly:

```go
r, err := get()
if err != nil {             // nil means "nothing"
    return err
}
```

**Structs and methods.** A struct groups fields; a method is a function with a receiver.

```go
type Account struct { Balance int64 }
func (a *Account) Add(n int64) { a.Balance += n }   // * = pointer: changes the original
```

Without `*`, the method gets a copy. `&x` means "the address of x".

**Slices and maps.** `[]string` is a growable list (`append`). `map[string]int64`
is a lookup table; `v, ok := m[k]` tells you whether the key existed. Loop with
`for i, v := range list`; `_` throws a value away. Map iteration order is random.

**Interfaces.** A set of methods. Any type that has them satisfies it, with no
declaration. That is why the coordinator can work with an in-memory shard, a
Raft group or a network client.

**Concurrency.**

| Syntax | Meaning |
|---|---|
| `go f()` | run `f` concurrently (a goroutine) |
| `ch := make(chan int)` | a channel: goroutines send `ch <- v` and receive `<-ch` |
| `close(ch)` | wakes all receivers; used as a "stop" signal |
| `select { case ... }` | wait for whichever channel is ready first |
| `sync.Mutex` | only one goroutine inside `Lock`/`Unlock` at a time |
| `sync.RWMutex` | many readers or one writer |
| `sync.WaitGroup` | wait for a group of goroutines to finish |
| `defer x()` | run `x` when this function returns |
| `context.Context` | carries a deadline or cancellation into a call |

A **data race** is two goroutines touching the same memory, at least one
writing, without coordination. `go test -race` detects races that happen during
the run; it cannot prove there are none.

**Tests** live in `_test.go` files: `func TestX(t *testing.T)`. `t.Fatalf` stops
the test; `t.Errorf` records a failure and continues.

## Part 2: the ideas

### The problem
Move money between accounts when machines crash, messages get lost and clients
retry, without ever creating or destroying money.

### Money as integers
`0.1 + 0.2 != 0.3` in floating point. Kosh stores `int64` paise.

### Idempotency
You send "pay 100" and the reply is lost. Did it happen? You cannot know. So
every request carries a unique **key**; the server remembers keys and their
results. Sending the same key again returns the first result and does nothing.
An error therefore means "unknown: retry with the same key".

### Deterministic state machine
The ledger is a function: (state, command) → (new state, result), with no
clock, randomness or I/O. Two machines that apply the same commands in the same
order end up identical.

### Replication and Raft
Keep 3 copies. **Raft** elects one **leader**; the leader appends each command
to a **log** and sends it to the followers. Once a **majority** (2 of 3) has
stored it, it is **committed**, then applied to every state machine. If the
leader dies, the others elect a new one with a higher **term** number. A new
leader always has every committed entry. A minority cannot commit anything, so
a partitioned old leader cannot change data. A **snapshot** saves the state so
old log entries can be deleted.

Kosh uses the `hashicorp/raft` library. **You did not implement Raft; do not say you did.**

### Linearizable reads
An old, cut-off leader may still believe it leads and answer with stale data.
Before reading, Kosh asks a majority to confirm leadership (`VerifyLeader`) and
waits until everything committed is applied (`Barrier`).

### Sharding
Split accounts across groups so they can grow: `hash(account) % 2`. Now a
transfer may touch two groups, and each has its own log.

### Two-phase commit (2PC)
1. **Prepare:** ask each side "can you?" and have it reserve what is needed.
2. **Commit or abort:** tell both the same decision.

The source moves the amount into **held** (not spendable, not yet gone). A side
that voted yes may not change its mind. The **coordinator** logs the decision
*before* announcing it. **Presumed abort:** no logged decision means nobody was
told to commit, so aborting is safe. A **tombstone** records an abort for a
transaction a shard has not seen, so a late prepare cannot hold money forever.

2PC's known weakness is that participants wait (**block**) if the coordinator
disappears. Kosh reduces that by replicating the coordinator's log with Raft, so
another coordinator takes over. It still blocks if the coordinator group or a
shard has no majority.

### Invariant
A statement that must always be true:
`balances + held + in transit == total deposited`.
Tests check it after breaking things.

### RPC and gRPC
A remote procedure call looks like a function call but crosses the network and
can fail *after* the work was done. gRPC is the library used. Messages here are
JSON (the Day 1 service uses protobuf).

### Docker
An **image** is a packaged program; a **container** is a running copy; a
**volume** is disk that survives the container; **Compose** starts many together.
