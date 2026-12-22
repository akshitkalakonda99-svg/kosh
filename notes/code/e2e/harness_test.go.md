# `e2e/harness_test.go`

The test harness for end-to-end tests: it builds the real programs, starts them as separate operating-system processes, and puts a breakable TCP proxy on the network links between them.

`e2e` means end-to-end. The `_test.go` suffix means this code exists only during `go test`.

## Lines 1–21

```go
// Package e2e runs the real binaries (shardd, coordd) as separate OS
// processes on loopback, with every inter-node link routed through a TCP
// proxy the tests can cut. Faults are real: SIGKILL, dropped connections.
package e2e

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/rpc"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)

```

Package comment, package name and imports.

## Lines 22–41

```go
var binDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "kosh-e2e-bin")
	if err != nil {
		panic(err)
	}
	binDir = dir
	build := func(race bool, name string) error {
		args := []string{"build"}
		if race {
			args = append(args, "-race")
		}
		args = append(args, "-o", filepath.Join(dir, name), "github.com/akshitkalakonda99-svg/kosh/cmd/"+name)
		out, err := exec.Command("go", args...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%v\n%s", err, out)
		}
		return nil
	}
```

`TestMain` is a special function: if present, Go calls it instead of running tests directly. It makes a temporary folder for binaries. `build` runs `go build` for one command, optionally with `-race`; `CombinedOutput` returns stdout and stderr together for the error message.

## Lines 42–56

```go
	for _, name := range []string{"shardd", "coordd", "kosh", "koshbench"} {
		// Race-instrumented binaries, so a data race inside a node fails the run.
		if err := build(true, name); err != nil {
			fmt.Fprintln(os.Stderr, "race build failed, falling back:", err)
			if err := build(false, name); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

```

Build the four programs with the race detector so a data race *inside a server process* is reported. If that fails it falls back to a normal build and prints why (so read the output: without `-race` the data-race check below proves nothing). `m.Run()` runs the tests; the folder is removed and the exit code passed on.

## Lines 57–66

```go
// ---- fault-injecting TCP proxy ------------------------------------------

type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  map[net.Conn]struct{}
}

```

A `proxy`: a listener, the real address it forwards to, a `down` flag, and the set of open connections (`map[net.Conn]struct{}` is Go's usual "set": the empty struct takes no memory). `mu` protects the last two.

## Lines 67–79

```go
func newProxy(t *testing.T, target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	go p.serve()
	t.Cleanup(func() { ln.Close(); p.Cut() })
	return p
}

func (p *proxy) Addr() string { return p.ln.Addr().String() }

```

`newProxy` listens on a free port, starts accepting in a goroutine, and cleans up after the test. `Addr` is what the other node is told to dial.

## Lines 80–89

```go
func (p *proxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

```

`track` records a connection so it can be closed later, unless the proxy is cut.

## Lines 90–121

```go
func (p *proxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		d, err := net.DialTimeout("tcp", p.target, time.Second)
		if err != nil || !p.track(c) {
			c.Close()
			if d != nil {
				d.Close()
			}
			continue
		}
		if !p.track(d) {
			c.Close()
			d.Close()
			continue
		}
		go func() {
			io.Copy(d, c)
			c.Close()
			d.Close()
		}()
		go func() {
			io.Copy(c, d)
			c.Close()
			d.Close()
		}()
	}
}

```

`serve`: for each incoming connection, dial the target; if the proxy is down or the dial failed, close. Otherwise copy bytes in both directions with two goroutines (`io.Copy`), closing both ends when either side finishes. `Accept` returns an error when the listener is closed, which ends the loop.

## Lines 122–140

```go
// Cut drops every open connection and refuses new ones until Heal.
func (p *proxy) Cut() {
	p.mu.Lock()
	p.down = true
	for c := range p.conns {
		c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
	p.mu.Unlock()
}

func (p *proxy) Heal() {
	p.mu.Lock()
	p.down = false
	p.mu.Unlock()
}

// ---- processes -------------------------------------------------------------

```

`Cut` marks the proxy down and closes every live connection; `Heal` allows new ones. This imitates a network partition on one direction of one link.

## Lines 141–150

```go
type proc struct {
	name string
	bin  string
	args []string
	log  string
	mu   sync.Mutex
	cmd  *exec.Cmd
	done chan struct{}
}

```

`proc`: one server process we can start and kill. `done` is closed when the process exits.

## Lines 151–170

```go
func (p *proc) Start(t *testing.T) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		t.Fatalf("%s already running", p.name)
	}
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(binDir, p.bin), p.args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	p.cmd, p.done = cmd, done
	go func() { cmd.Wait(); f.Close(); close(done) }()
}

```

`Start` runs the binary with its output appended to a log file. A goroutine calls `cmd.Wait()` (which reaps the process), closes the file and closes `done`.

## Lines 171–183

```go
// Kill is SIGKILL: no shutdown hooks, no flushing. Idempotent.
func (p *proc) Kill() {
	p.mu.Lock()
	cmd, done := p.cmd, p.done
	p.cmd = nil
	p.mu.Unlock()
	if cmd == nil {
		return
	}
	cmd.Process.Kill()
	<-done
}

```

`Kill` sends SIGKILL, which the program cannot catch: no cleanup, like a crash or power loss for that process (the machine's disk cache survives, so it is not a true power cut). It waits for the exit. Calling it twice is harmless.

## Lines 184–198

```go
// Running reports whether the process is still alive (it may have crashed itself).
func (p *proc) Running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return false
	}
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

```

`Running`: the `select` with a `default` checks whether `done` is closed **without blocking**.

## Lines 199–211

```go
// Reap clears a process that exited on its own so it can be started again.
func (p *proc) Reap() {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done != nil {
		<-done
	}
	p.mu.Lock()
	p.cmd = nil
	p.mu.Unlock()
}

```

`Reap` waits for a process that exited by itself and clears it so `Start` can run again.

## Lines 212–218

```go
// ---- the cluster -------------------------------------------------------------

const (
	nShards   = 2
	nReplicas = 3
)

```

Cluster shape: 2 shards, 3 replicas each (and 3 coordinators).

## Lines 219–236

```go
type cluster struct {
	t        *testing.T
	dir      string
	crashDir string
	shards   [nShards][nReplicas]*proc
	coords   [nReplicas]*proc

	coordGRPC [nReplicas]string // direct gRPC addresses of the coordinators
	coordHTTP [nReplicas]string // their health and metrics endpoints
	// raft links: raftLinks[group][from][to], group 0..nShards-1 shards, nShards = coordinators
	raftLinks [nShards + 1][nReplicas][nReplicas]*proxy
	// shardLinks[coord][shard][replica]: coordinator -> shard replica gRPC
	shardLinks [nReplicas][nShards][nReplicas]*proxy

	client *rpc.CoordClient
	router shard.Router
}

```

Everything the tests need: processes, addresses, and the proxies. `raftLinks[group][from][to]` is the proxy that node `from` uses to reach node `to` for Raft. `shardLinks[coord][shard][replica]` is the one a coordinator uses to reach a shard replica. Arrays with constant sizes (`[nShards][nReplicas]`) are fixed-size Go arrays.

## Lines 237–242

```go
// nextPort walks a range below the OS's ephemeral ports (32768 and up on
// Linux). A port from ":0" could be grabbed by any outgoing connection in the
// window between choosing it and the node binding it, or while the node is
// down waiting to be restarted.
var nextPort = 20000 + os.Getpid()%5000

```

Ports are picked below the range the operating system uses for outgoing connections (32768+ on Linux). Starting at a point based on the process id reduces clashes between parallel test runs. This replaced a "port already in use" flake.

## Lines 243–257

```go
func freeAddr(t *testing.T) string {
	for ; nextPort < 32000; nextPort++ {
		addr := fmt.Sprintf("127.0.0.1:%d", nextPort)
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		ln.Close()
		nextPort++
		return addr
	}
	t.Fatal("no free port")
	return ""
}

```

`freeAddr` walks forward until a port can be listened on, closes it and returns the address. There is still a tiny window in which another program could take it.

## Lines 258–277

```go
func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), router: shard.NewRouter(nShards)}
	c.crashDir = filepath.Join(c.dir, "crash")
	os.MkdirAll(c.crashDir, 0o755)
	os.MkdirAll(filepath.Join(c.dir, "logs"), 0o755)

	// Real addresses.
	var shardRaft, shardGRPC [nShards][nReplicas]string
	var coordRaft [nReplicas]string
	for s := 0; s < nShards; s++ {
		for r := 0; r < nReplicas; r++ {
			shardRaft[s][r], shardGRPC[s][r] = freeAddr(t), freeAddr(t)
		}
	}
	for r := 0; r < nReplicas; r++ {
		coordRaft[r], c.coordGRPC[r] = freeAddr(t), freeAddr(t)
		c.coordHTTP[r] = freeAddr(t)
	}
	ids := []string{"n0", "n1", "n2"}
```

`newCluster`: temporary directories, then choose all real addresses: Raft and gRPC for each shard replica, and Raft, gRPC and HTTP for each coordinator.

## Lines 278–297

```go
	peers := func(addrs [nReplicas]string) string {
		var p []string
		for i, a := range addrs {
			p = append(p, ids[i]+"="+a)
		}
		return strings.Join(p, ",")
	}
	// Proxies for every ordered pair, and the per-node dial overrides.
	dial := func(group, from int, addrs [nReplicas]string) string {
		var p []string
		for to := 0; to < nReplicas; to++ {
			if to == from {
				continue
			}
			px := newProxy(t, addrs[to])
			c.raftLinks[group][from][to] = px
			p = append(p, ids[to]+"="+px.Addr())
		}
		return strings.Join(p, ",")
	}
```

Two helpers. `peers` formats `n0=addr,n1=addr,n2=addr`. `dial` creates a proxy from node `from` to each *other* node and returns the override list, so Raft traffic goes through proxies while the advertised address stays the real one.

## Lines 298–308

```go
	for s := 0; s < nShards; s++ {
		for r := 0; r < nReplicas; r++ {
			name := fmt.Sprintf("shard%d-%s", s, ids[r])
			c.shards[s][r] = &proc{name: name, bin: "shardd", log: filepath.Join(c.dir, "logs", name+".log"), args: []string{
				"-id", ids[r], "-dir", filepath.Join(c.dir, "data", name),
				"-raft-bind", shardRaft[s][r], "-grpc-bind", shardGRPC[s][r],
				"-raft-peers", peers(shardRaft[s]), "-raft-dial", dial(s, r, shardRaft[s]),
				"-snapshot-threshold", "200",
			}}
		}
	}
```

Describe (not yet start) the 6 shard processes and their command-line flags. A snapshot every 200 entries makes snapshotting happen during tests.

## Lines 309–329

```go
	for r := 0; r < nReplicas; r++ {
		name := fmt.Sprintf("coord-%s", ids[r])
		args := []string{
			"-id", ids[r], "-dir", filepath.Join(c.dir, "data", name),
			"-raft-bind", coordRaft[r], "-grpc-bind", c.coordGRPC[r],
			"-raft-peers", peers(coordRaft), "-raft-dial", dial(nShards, r, coordRaft),
			"-sweep-idle", "2s", "-crash-dir", c.crashDir,
			"-http-bind", c.coordHTTP[r],
		}
		for s := 0; s < nShards; s++ {
			var sp []string
			for sr := 0; sr < nReplicas; sr++ {
				px := newProxy(t, shardGRPC[s][sr])
				c.shardLinks[r][s][sr] = px
				sp = append(sp, ids[sr]+"="+px.Addr())
			}
			args = append(args, "-shard", strings.Join(sp, ","))
		}
		c.coords[r] = &proc{name: name, bin: "coordd", log: filepath.Join(c.dir, "logs", name+".log"), args: args}
	}

```

The 3 coordinator processes. `-sweep-idle 2s` resolves stuck transactions quickly; `-crash-dir` enables the test-only crash points. Each coordinator gets its own proxy to every shard replica.

## Lines 330–347

```go
	t.Cleanup(func() {
		if c.client != nil {
			c.client.Close()
		}
		c.killAll()
		// A node that logged a data race or a panic fails the test even if
		// every assertion passed (a crash we injected ourselves is os.Exit, not a panic).
		for _, p := range c.all() {
			b, _ := os.ReadFile(p.log)
			if strings.Contains(string(b), "DATA RACE") || strings.Contains(string(b), "panic:") {
				t.Errorf("%s logged a race or panic, see %s", p.name, p.log)
				t.Logf("%s", b)
			}
		}
		if t.Failed() {
			c.dumpLogs()
		}
	})
```

Registered before starting, so it runs even if start-up fails: close the client, kill everything, then **fail the test if any server log contains "DATA RACE" or "panic:"**. If the test failed, print the log tails.

## Lines 348–368

```go
	for s := 0; s < nShards; s++ {
		for r := 0; r < nReplicas; r++ {
			c.shards[s][r].Start(t)
		}
	}
	for r := 0; r < nReplicas; r++ {
		c.coords[r].Start(t)
	}
	m := map[string]string{}
	for i, a := range c.coordGRPC {
		m[ids[i]] = a
	}
	cl, err := rpc.NewCoordClient(m, ids)
	if err != nil {
		t.Fatal(err)
	}
	c.client = cl
	c.waitHealthy(30 * time.Second)
	return c
}

```

Start the 6 shard nodes, then the 3 coordinators, make a client that knows all coordinator addresses, and wait until the cluster answers.

## Lines 369–382

```go
func (c *cluster) all() []*proc {
	var ps []*proc
	for s := range c.shards {
		ps = append(ps, c.shards[s][:]...)
	}
	return append(ps, c.coords[:]...)
}

func (c *cluster) killAll() {
	for _, p := range c.all() {
		p.Kill()
	}
}

```

`all` lists the 9 processes; `append(ps, x[:]...)` turns an array into a slice and appends each element. `killAll` kills them.

## Lines 383–392

```go
// restartAll starts every process that is not running.
func (c *cluster) startDead() {
	for _, p := range c.all() {
		if !p.Running() {
			p.Reap()
			p.Start(c.t)
		}
	}
}

```

`startDead` restarts whatever is not running. (The comment calls it `restartAll`; the comment is out of date.)

## Lines 393–403

```go
func (c *cluster) dumpLogs() {
	for _, p := range c.all() {
		b, _ := os.ReadFile(p.log)
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		if len(lines) > 25 {
			lines = lines[len(lines)-25:]
		}
		c.t.Logf("---- %s (%s)\n%s", p.name, p.log, strings.Join(lines, "\n"))
	}
}

```

`dumpLogs` prints the last 25 lines of each log.

## Lines 404–418

```go
// waitHealthy returns once the coordinator leader is serving and every shard
// has a leader (CheckGlobal touches all of them).
func (c *cluster) waitHealthy(timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := c.client.Check(); err == nil {
			return
		} else if time.Now().After(deadline) {
			c.t.Fatalf("cluster not healthy after %v: %v", timeout, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

```

`waitHealthy` polls `Check` every 100 ms; `Check` needs an active coordinator and a leader in each shard.

## Lines 419–432

```go
// coordLeader returns the index of the coordinator node that is serving, or -1.
func (c *cluster) coordLeader() int {
	for i, p := range c.coords {
		if !p.Running() {
			continue
		}
		st, err := rpc.StatusOf(c.coordGRPC[i], time.Second)
		if err == nil && st.Active {
			return i
		}
	}
	return -1
}

```

`coordLeader` asks each running coordinator for its status and returns the one that says it is active.

## Lines 433–446

```go
func (c *cluster) waitCoordLeader(timeout time.Duration) int {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if l := c.coordLeader(); l >= 0 {
			return l
		}
		if time.Now().After(deadline) {
			c.t.Fatal("no active coordinator")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

```

Same, but wait up to `timeout` for one to exist.

## Lines 447–468

```go
// isolate cuts every raft link into and out of one member of a group
// (group nShards is the coordinators).
func (c *cluster) isolate(group, idx int) {
	for a := 0; a < nReplicas; a++ {
		for b := 0; b < nReplicas; b++ {
			if a != b && (a == idx || b == idx) {
				c.raftLinks[group][a][b].Cut()
			}
		}
	}
}

func (c *cluster) heal(group, idx int) {
	for a := 0; a < nReplicas; a++ {
		for b := 0; b < nReplicas; b++ {
			if a != b && (a == idx || b == idx) {
				c.raftLinks[group][a][b].Heal()
			}
		}
	}
}

```

`isolate` cuts every **Raft** link to and from one member; `heal` restores them. Important: the member's gRPC port is still reachable by clients, and a coordinator's links to shards are separate. So this is a Raft-level partition, not a full network disconnection.

## Lines 469–481

```go
// cutShard drops coordinator node co's connections to every replica of a shard.
func (c *cluster) cutShard(co, s int) {
	for r := 0; r < nReplicas; r++ {
		c.shardLinks[co][s][r].Cut()
	}
}

func (c *cluster) healShard(co, s int) {
	for r := 0; r < nReplicas; r++ {
		c.shardLinks[co][s][r].Heal()
	}
}

```

`cutShard` / `healShard`: break or restore one coordinator's connections to one shard.

## Lines 482–493

```go
// ---- helpers ------------------------------------------------------------------

// acct names an account that lives on the wanted shard.
func (c *cluster) acct(prefix string, i, shardIdx int) string {
	for n := 0; ; n++ {
		a := fmt.Sprintf("%s-%d-%d", prefix, i, n)
		if c.router.ShardOf(a) == shardIdx {
			return a
		}
	}
}

```

`acct` tries names until one hashes to the wanted shard.

## Lines 494–496

```go
func writeFile(path string) error { return os.WriteFile(path, []byte("x"), 0o644) }

func statusOf(addr string) (rpc.StatusResp, error) { return rpc.StatusOf(addr, time.Second) }
```

Two one-line helpers: write a marker file (used to trigger a crash) and ask one node for its status.
