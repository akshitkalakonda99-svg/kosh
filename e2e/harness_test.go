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

// ---- fault-injecting TCP proxy ------------------------------------------

type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  map[net.Conn]struct{}
}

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

func (p *proxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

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

type proc struct {
	name string
	bin  string
	args []string
	log  string
	mu   sync.Mutex
	cmd  *exec.Cmd
	done chan struct{}
}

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

// ---- the cluster -------------------------------------------------------------

const (
	nShards   = 2
	nReplicas = 3
)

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

// nextPort walks a range below the OS's ephemeral ports (32768 and up on
// Linux). A port from ":0" could be grabbed by any outgoing connection in the
// window between choosing it and the node binding it, or while the node is
// down waiting to be restarted.
var nextPort = 20000 + os.Getpid()%5000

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

// restartAll starts every process that is not running.
func (c *cluster) startDead() {
	for _, p := range c.all() {
		if !p.Running() {
			p.Reap()
			p.Start(c.t)
		}
	}
}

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

func writeFile(path string) error { return os.WriteFile(path, []byte("x"), 0o644) }

func statusOf(addr string) (rpc.StatusResp, error) { return rpc.StatusOf(addr, time.Second) }
