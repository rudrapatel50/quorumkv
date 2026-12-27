/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestExample(t *testing.T) {
	ck := MakeClerk([]string{"localhost:9001"})
	_ = ck
	t.Log("stub test, replace with your own")
}

/*
Step 1: one server, no network, no disk. The tests call ClientRequest
directly, the same way the RPC library will call it later.
*/

// newServer starts a cluster of one server with an empty data directory.
func newServer(t *testing.T) *KVServer {
	t.Helper()
	kv := MakeKVServer([]string{"localhost:9001"}, 0, t.TempDir())
	t.Cleanup(kv.Kill)
	return kv
}

var testSeq Seq

// request sends one operation and checks both parts of the reply.
func request(t *testing.T, kv *KVServer, op, key, value string, wantErr Err, wantValue string) {
	t.Helper()
	testSeq++ // every request here is a new one, not a retry
	args := ClientArgs{Op: op, Key: key, Value: value, ClerkId: 1, Seq: testSeq}
	var reply ClientReply
	if err := kv.ClientRequest(args, &reply); err != nil {
		t.Fatalf("%s %q: ClientRequest returned error %v, want nil", op, key, err)
	}
	if reply.Err != wantErr || reply.Value != wantValue {
		t.Fatalf("%s %q: got Err=%q Value=%q, want Err=%q Value=%q",
			op, key, reply.Err, reply.Value, wantErr, wantValue)
	}
}

func TestStep1GetMissing(t *testing.T) {
	kv := newServer(t)
	request(t, kv, OpGet, "x", "", ErrNoKey, "")
}

func TestStep1Put(t *testing.T) {
	kv := newServer(t)
	request(t, kv, OpPut, "x", "old", OK, "")
	request(t, kv, OpPut, "y", "other", OK, "")
	request(t, kv, OpGet, "x", "", OK, "old")
	request(t, kv, OpPut, "x", "new", OK, "")
	request(t, kv, OpGet, "x", "", OK, "new")
	request(t, kv, OpGet, "y", "", OK, "other")
}

// A key that holds "" exists, so it is not the same as a missing key.
func TestStep1PutEmptyValue(t *testing.T) {
	kv := newServer(t)
	request(t, kv, OpPut, "x", "", OK, "")
	request(t, kv, OpGet, "x", "", OK, "")
}

// Append replies with the value from before the change.
func TestStep1Append(t *testing.T) {
	kv := newServer(t)
	request(t, kv, OpAppend, "x", "7", OK, "")
	request(t, kv, OpAppend, "x", "42", OK, "7")
	request(t, kv, OpGet, "x", "", OK, "742")
}

// Each server needs its own map. Sharing one would hide replication bugs later.
func TestStep1ServersAreSeparate(t *testing.T) {
	kv1, kv2 := newServer(t), newServer(t)
	request(t, kv1, OpPut, "x", "1", OK, "")
	request(t, kv2, OpGet, "x", "", ErrNoKey, "")
}

/*
Step 2: retries. A lost reply makes a clerk send the same (ClerkId, Seq)
again. The server must not do the work twice.
*/

// send is like request, but the test picks the clerk and sequence number.
func send(t *testing.T, kv *KVServer, clerk ClerkId, seq Seq, op, key, value string) ClientReply {
	t.Helper()
	args := ClientArgs{Op: op, Key: key, Value: value, ClerkId: clerk, Seq: seq}
	var reply ClientReply
	if err := kv.ClientRequest(args, &reply); err != nil {
		t.Fatalf("%s %q: ClientRequest returned error %v, want nil", op, key, err)
	}
	return reply
}

// wantKey reads with a clerk the tests use for nothing else.
func wantKey(t *testing.T, kv *KVServer, key, want string) {
	t.Helper()
	testSeq++
	if got := send(t, kv, 999, testSeq, OpGet, key, ""); got.Value != want {
		t.Fatalf("%q holds %q, want %q", key, got.Value, want)
	}
}

func TestStep2RetriedAppend(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	first := send(t, kv, 1, 2, OpAppend, "x", "42")
	retry := send(t, kv, 1, 2, OpAppend, "x", "42")
	wantKey(t, kv, "x", "742")
	if retry != first {
		t.Fatalf("retry got %+v, want the same reply as the first time, %+v", retry, first)
	}
}

// A retried Put must not wipe out a write another clerk made in between.
func TestStep2RetriedPut(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "mine")
	send(t, kv, 2, 1, OpPut, "x", "theirs")
	send(t, kv, 1, 1, OpPut, "x", "mine")
	wantKey(t, kv, "x", "theirs")
}

// Two clerks can use the same Seq. Those are different requests.
func TestStep2ClerksAreSeparate(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpAppend, "x", "a")
	send(t, kv, 2, 1, OpAppend, "x", "b")
	wantKey(t, kv, "x", "ab")
}

// Sending the same text twice on purpose uses a new Seq, so both count.
func TestStep2NewSeqIsNewRequest(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpAppend, "x", "a")
	send(t, kv, 1, 2, OpAppend, "x", "a")
	wantKey(t, kv, "x", "aa")
}

// The network can deliver a copy late, after the clerk has moved on.
func TestStep2LateCopy(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpAppend, "x", "a")
	send(t, kv, 1, 2, OpAppend, "x", "b")
	send(t, kv, 1, 1, OpAppend, "x", "a")
	wantKey(t, kv, "x", "ab")
}

/*
Step 3: network. Real clerks talk to a server over TCP.
*/

// serve puts service on a free local port and returns its address.
func serve(t *testing.T, service any) string {
	t.Helper()
	srv := rpc.NewServer()
	if err := srv.RegisterName("KVServer", service); err != nil {
		t.Fatal(err)
	}
	l := listen(t)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()
	return l.Addr().String()
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestStep3SplitCSV(t *testing.T) {
	got := splitCSV(" a:1, b:2 ,,c:3,")
	if want := []string{"a:1", "b:2", "c:3"}; !slices.Equal(got, want) {
		t.Fatalf("splitCSV gave %q, want %q", got, want)
	}
}

func TestStep3ClerkOverNetwork(t *testing.T) {
	ck := MakeClerk([]string{serve(t, newServer(t))})
	if got := ck.Get("x"); got != "" {
		t.Fatalf("Get of a missing key = %q, want empty", got)
	}
	ck.Put("x", "7")
	if old := ck.Append("x", "42"); old != "7" {
		t.Fatalf("Append returned %q, want %q", old, "7")
	}
	if got := ck.Get("x"); got != "742" {
		t.Fatalf("Get = %q, want %q", got, "742")
	}
}

// checkAppends reads key and checks that all count pieces are there exactly once.
func checkAppends(t *testing.T, ck *Clerk, key string, count int) []string {
	t.Helper()
	pieces := strings.Fields(ck.Get(key))
	seen := map[string]int{}
	for _, p := range pieces {
		seen[p]++
		if seen[p] > 1 {
			t.Fatalf("%q was applied twice", p)
		}
	}
	if len(pieces) != count {
		t.Fatalf("%d appends survived, want %d", len(pieces), count)
	}
	return pieces
}

// Eight clerks make 1,000 writes at once, all to the same key.
func TestStep3EightClerks(t *testing.T) {
	servers := []string{serve(t, newServer(t))}
	const clerks, each = 8, 125
	var wg sync.WaitGroup
	for c := range clerks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := MakeClerk(servers)
			for i := range each {
				ck.Append("x", fmt.Sprintf("%d:%d ", c, i))
			}
		}()
	}
	wg.Wait()

	// each clerk's own writes must also be in the order it made them
	next := make([]int, clerks)
	for _, p := range checkAppends(t, MakeClerk(servers), "x", clerks*each) {
		var c, i int
		fmt.Sscanf(p, "%d:%d", &c, &i)
		if i != next[c] {
			t.Fatalf("clerk %d: found write %d, want %d", c, i, next[c])
		}
		next[c]++
	}
}

// Many goroutines may share one clerk.
func TestStep3SharedClerk(t *testing.T) {
	ck := MakeClerk([]string{serve(t, newServer(t))})
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck.Append("x", fmt.Sprintf("%d ", i))
		}()
	}
	wg.Wait()
	checkAppends(t, ck, "x", 200)
}

// lossyServer does the work every time, but loses every other reply.
type lossyServer struct {
	kv    *KVServer
	calls atomic.Int64
}

func (l *lossyServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	err := l.kv.ClientRequest(args, reply)
	if l.calls.Add(1)%2 == 1 {
		return errors.New("reply lost")
	}
	return err
}

func TestStep3LostReplies(t *testing.T) {
	ck := MakeClerk([]string{serve(t, &lossyServer{kv: newServer(t)})})
	want := ""
	for i := range 10 {
		piece := fmt.Sprintf("%d ", i)
		if old := ck.Append("x", piece); old != want {
			t.Fatalf("append %d returned %q, want %q", i, old, want)
		}
		want += piece
	}
	if got := ck.Get("x"); got != want {
		t.Fatalf("Get = %q, want %q", got, want)
	}
}

// The clerk must get past servers that are off, killed, or never answer.
func TestStep3BadServers(t *testing.T) {
	off := listen(t)
	off.Close()
	killed := newServer(t)
	killedAddr := serve(t, killed)
	killed.Kill()
	silent := listen(t) // the connection opens, but nobody ever replies

	ck := MakeClerk([]string{off.Addr().String(), killedAddr, silent.Addr().String(), serve(t, newServer(t))})
	ck.Put("x", "7")
	if got := ck.Get("x"); got != "7" {
		t.Fatalf("Get = %q, want %q", got, "7")
	}
}

func TestStep3KilledServer(t *testing.T) {
	kv := newServer(t)
	kv.Kill()
	if got := send(t, kv, 1, 1, OpPut, "x", "7"); got.Err != ErrShutdown {
		t.Fatalf("a killed server replied %q, want %q", got.Err, ErrShutdown)
	}
}

/*
Step 4: disk. A restarted server must still have every write it confirmed.
*/

// restart kills kv and starts a new server on the same data directory.
func restart(t *testing.T, kv *KVServer) *KVServer {
	t.Helper()
	kv.Kill()
	next := MakeKVServer(kv.peers, kv.me, kv.dataDir)
	t.Cleanup(next.Kill)
	return next
}

func readLog(t *testing.T, kv *KVServer) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(kv.dataDir, "kv.log"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// serverWithLog starts a server on a new directory holding this log.
func serverWithLog(t *testing.T, log []byte) *KVServer {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kv.log"), log, 0o644); err != nil {
		t.Fatal(err)
	}
	kv := MakeKVServer([]string{"localhost:9001"}, 0, dir)
	t.Cleanup(kv.Kill)
	return kv
}

func TestStep4Restart(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "old")
	send(t, kv, 1, 2, OpPut, "x", "7")
	send(t, kv, 2, 1, OpAppend, "x", "42")
	send(t, kv, 2, 2, OpPut, "odd \xff\x00\n", "\xfe\n\x00")
	for range 2 { // twice, because a restart must not damage the log
		kv = restart(t, kv)
		wantKey(t, kv, "x", "742")
		wantKey(t, kv, "odd \xff\x00\n", "\xfe\n\x00")
	}
}

// A clerk may retry after the server it was talking to has restarted.
func TestStep4RetryAfterRestart(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	first := send(t, kv, 1, 2, OpAppend, "x", "42")
	kv = restart(t, kv)
	if retry := send(t, kv, 1, 2, OpAppend, "x", "42"); retry != first {
		t.Fatalf("retry got %+v, want the same reply as before the restart, %+v", retry, first)
	}
	wantKey(t, kv, "x", "742")
}

// By the time a reply comes back, the write must already be in the file.
func TestStep4SavedBeforeReply(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	wantKey(t, serverWithLog(t, readLog(t, kv)), "x", "7")
}

func TestStep4GetIsNotLogged(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	before := len(readLog(t, kv))
	send(t, kv, 1, 2, OpGet, "x", "")
	if after := len(readLog(t, kv)); after != before {
		t.Fatalf("a Get grew the log from %d to %d bytes", before, after)
	}
}

// Cut the last record short at every possible byte. The server must start,
// keep the writes before it, and still be able to save new ones.
func TestStep4HalfWrittenRecord(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "confirmed")
	good := len(readLog(t, kv))
	send(t, kv, 1, 2, OpPut, "x", "half written")
	log := readLog(t, kv)

	check := func(name string, broken []byte) {
		kv := serverWithLog(t, broken)
		if got := send(t, kv, 2, 1, OpGet, "x", ""); got.Value != "confirmed" {
			t.Fatalf("%s: x holds %q, want %q", name, got.Value, "confirmed")
		}
		send(t, kv, 2, 2, OpPut, "y", "new")
		kv = restart(t, kv)
		if got := send(t, kv, 2, 3, OpGet, "y", ""); got.Value != "new" {
			t.Fatalf("%s: a write made after recovery was lost", name)
		}
	}
	for cut := good; cut < len(log); cut++ {
		check(fmt.Sprintf("cut at byte %d of %d", cut, len(log)), log[:cut])
	}

	// the file can also reach full size before its contents arrive
	check("zeros", append(slices.Clone(log[:good]), make([]byte, 100)...))
	wrong := slices.Clone(log)
	wrong[len(wrong)-1] ^= 1
	check("wrong last byte", wrong)
}

// Damage to an older record means confirmed data is gone. Refuse to start
// instead of quietly dropping it and everything after it.
func TestStep4DamagedLog(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	first := len(readLog(t, kv))
	send(t, kv, 1, 2, OpPut, "y", "8")
	log := readLog(t, kv)
	log[first-1] ^= 1

	defer func() {
		if recover() == nil {
			t.Fatal("the server started on a damaged log")
		}
	}()
	serverWithLog(t, log)
}

// TestMain lets a test start this program as a real, separate server.
func TestMain(m *testing.M) {
	if os.Getenv("P3_RUN_MAIN") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

// startProcess runs a real server and waits until it accepts connections.
func startProcess(t *testing.T, addr, dir string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-mode", "kvserver", "-addr", addr, "-me", "0", "-peers", addr, "-data", dir)
	cmd.Env = append(os.Environ(), "P3_RUN_MAIN=1")
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	for range 500 {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			return cmd
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the server never started")
	return nil
}

// Kill the server with kill -9 while four clerks are writing. They retry
// until it is back, so every append must be there exactly once.
func TestStep4KillNine(t *testing.T) {
	l := listen(t)
	addr, dir := l.Addr().String(), t.TempDir()
	l.Close()
	server := startProcess(t, addr, dir)

	var stop atomic.Bool
	var total atomic.Int64
	var wg sync.WaitGroup
	for c := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := MakeClerk([]string{addr})
			for i := 0; !stop.Load(); i++ {
				ck.Append("x", fmt.Sprintf("%d:%d ", c, i))
				total.Add(1)
			}
		}()
	}
	for range 5 {
		time.Sleep(150 * time.Millisecond)
		server.Process.Kill() // the same as kill -9
		server.Wait()
		server = startProcess(t, addr, dir)
	}
	stop.Store(true)
	wg.Wait()
	server.Process.Kill()
	server.Wait()
	startProcess(t, addr, dir)
	if total.Load() < 20 {
		t.Fatalf("only %d appends finished, too few to test anything", total.Load())
	}
	checkAppends(t, MakeClerk([]string{addr}), "x", int(total.Load()))
	t.Logf("%d confirmed appends survived 6 kills", total.Load())
}

/*
Step 5: elections. Several servers agree on one leader, and replace it
when it goes quiet.
*/

// cluster is a group of servers whose links the test can cut. Every server
// reaches every other one through its own gate, which can be closed.
type cluster struct {
	t    *testing.T
	mu   sync.Mutex
	kvs  []*KVServer
	cut  []bool     // servers cut off from all the others
	addr [][]string // addr[i][j] is where server i finds server j
}

type gate struct {
	c        *cluster
	from, to int
}

func (g *gate) server() (*KVServer, error) {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	if g.from != g.to && (g.c.cut[g.from] || g.c.cut[g.to]) {
		return nil, errors.New("link is cut")
	}
	return g.c.kvs[g.to], nil
}

func (g *gate) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return kv.RequestVote(args, reply)
}

func (g *gate) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return kv.AppendEntries(args, reply)
}

func (g *gate) ClientRequest(args ClientArgs, reply *ClientReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return kv.ClientRequest(args, reply)
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, kvs: make([]*KVServer, n), cut: make([]bool, n)}
	c.mu.Lock() // the gates wait until every server exists
	defer c.mu.Unlock()
	for i := range n {
		c.addr = append(c.addr, make([]string, n))
		for j := range n {
			c.addr[i][j] = serve(t, &gate{c, i, j})
		}
	}
	for i := range n {
		c.kvs[i] = MakeKVServer(c.addr[i], i, t.TempDir())
	}
	t.Cleanup(func() {
		for i := range n {
			c.server(i).Kill()
		}
	})
	return c
}

func (c *cluster) server(i int) *KVServer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.kvs[i]
}

func (c *cluster) setCut(i int, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[i] = cut
}

func (c *cluster) restart(i int) {
	old := c.server(i)
	old.Kill()
	next := MakeKVServer(old.peers, old.me, old.dataDir)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kvs[i] = next
}

// clerkAddrs lists each server by the gate that is never cut.
func (c *cluster) clerkAddrs() []string {
	var addrs []string
	for i := range c.addr {
		addrs = append(addrs, c.addr[i][i])
	}
	return addrs
}

func (c *cluster) state(i int) (term int, r role, leaderId int, alive bool) {
	kv := c.server(i)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.term, kv.role, kv.leader, !kv.isDead()
}

// waitLeader waits until all the listed servers agree on one of them as leader.
func (c *cluster) waitLeader(servers ...int) (leaderId, term int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		firstTerm, _, l, _ := c.state(servers[0])
		agreed := slices.Contains(servers, l)
		for _, i := range servers {
			term, r, seen, alive := c.state(i)
			if !alive || term != firstTerm || seen != l || (r == leader) != (i == l) {
				agreed = false
			}
		}
		if agreed {
			return l, firstTerm
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("servers %v did not agree on a leader within 10 seconds", servers)
	return 0, 0
}

// others lists every server except the given ones.
func (c *cluster) others(except ...int) []int {
	var rest []int
	for i := range c.addr {
		if !slices.Contains(except, i) {
			rest = append(rest, i)
		}
	}
	return rest
}

// A healthy cluster picks a leader, and heartbeats keep it in place.
func TestStep5LeaderIsStable(t *testing.T) {
	for _, n := range []int{3, 5} {
		c := newCluster(t, n)
		l, term := c.waitLeader(c.others()...)
		time.Sleep(1500 * time.Millisecond) // several election timeouts
		if l2, term2 := c.waitLeader(c.others()...); l2 != l || term2 != term {
			t.Fatalf("%d servers: leader changed from %d (term %d) to %d (term %d) with nothing wrong",
				n, l, term, l2, term2)
		}
	}
}

func TestStep5LeaderCrashes(t *testing.T) {
	c := newCluster(t, 3)
	old, term := c.waitLeader(0, 1, 2)
	c.server(old).Kill()
	_, newTerm := c.waitLeader(c.others(old)...)
	if newTerm <= term {
		t.Fatalf("the new leader has term %d, want more than %d", newTerm, term)
	}
	c.restart(old)
	c.waitLeader(0, 1, 2)
}

// One server out of three must never elect itself.
func TestStep5NoMajority(t *testing.T) {
	c := newCluster(t, 3)
	l, _ := c.waitLeader(0, 1, 2)
	rest := c.others(l)
	c.server(l).Kill()
	c.server(rest[0]).Kill()
	for range 150 {
		if _, r, _, _ := c.state(rest[1]); r == leader {
			t.Fatal("a server became leader without a majority")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.restart(rest[0])
	c.waitLeader(rest...)
}

// A leader that is cut off still thinks it leads. It must give up once it
// hears about the newer term.
func TestStep5LeaderCutOff(t *testing.T) {
	c := newCluster(t, 3)
	old, term := c.waitLeader(0, 1, 2)
	c.setCut(old, true)
	c.waitLeader(c.others(old)...)
	c.setCut(old, false)
	if _, newTerm := c.waitLeader(0, 1, 2); newTerm <= term {
		t.Fatalf("after healing the term is %d, want more than %d", newTerm, term)
	}
}

func askVote(t *testing.T, kv *KVServer, term, candidate int) bool {
	t.Helper()
	var reply RequestVoteReply
	if err := kv.RequestVote(RequestVoteArgs{Term: term, Candidate: candidate}, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Granted
}

func TestStep5OneVotePerTerm(t *testing.T) {
	kv := newCluster(t, 3).server(0)
	if !askVote(t, kv, 100, 1) {
		t.Fatal("refused the first candidate of a new term")
	}
	if askVote(t, kv, 100, 2) {
		t.Fatal("voted for two candidates in one term")
	}
	if askVote(t, kv, 99, 1) || askVote(t, kv, 99, 2) {
		t.Fatal("voted in a term that is already over")
	}
	kv = restart(t, kv)
	if askVote(t, kv, 100, 2) {
		t.Fatal("forgot its vote after a restart and voted again")
	}
}

func TestStep5OnlyLeaderAnswers(t *testing.T) {
	c := newCluster(t, 3)
	l, _ := c.waitLeader(0, 1, 2)
	f := c.others(l)[0]
	want := ClientReply{Err: ErrWrongLeader, LeaderHint: c.addr[f][l]}
	if got := send(t, c.server(f), 1, 1, OpGet, "x", ""); got != want {
		t.Fatalf("a follower replied %+v, want %+v", got, want)
	}
	ck := MakeClerk(c.clerkAddrs()) // must find the leader by itself
	ck.Put("x", "7")
	if got := ck.Get("x"); got != "7" {
		t.Fatalf("Get = %q, want %q", got, "7")
	}
}

// Every round takes out the leader and one more server, by crashing them or
// cutting them off. The other three must elect a new leader, and no term may
// ever have two.
func TestStep5Chaos(t *testing.T) {
	const n, rounds = 5, 6
	c := newCluster(t, n)

	leaders := map[int]int{} // term -> the leader we saw
	clash := ""
	done, stopped := make(chan bool), make(chan bool)
	go func() {
		defer close(stopped)
		for {
			for i := range n {
				term, r, _, alive := c.state(i)
				if !alive || r != leader {
					continue
				}
				if other, ok := leaders[term]; ok && other != i {
					clash = fmt.Sprintf("servers %d and %d both led term %d", other, i, term)
				}
				leaders[term] = i
			}
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()

	for range rounds {
		first, _ := c.waitLeader(c.others()...)
		rest := c.others(first)
		second := rest[rand.IntN(len(rest))]
		for _, i := range []int{first, second} {
			if rand.IntN(2) == 0 {
				c.server(i).Kill()
			} else {
				c.setCut(i, true)
			}
		}
		c.waitLeader(c.others(first, second)...)
		for _, i := range []int{first, second} {
			c.setCut(i, false)
			if c.server(i).isDead() {
				c.restart(i)
			}
		}
	}
	c.waitLeader(c.others()...)

	close(done)
	<-stopped
	if clash != "" {
		t.Fatal(clash)
	}
	if len(leaders) <= rounds {
		t.Fatalf("saw only %d leaders in %d rounds, so this tested too little", len(leaders), rounds)
	}
	t.Logf("%d terms had a leader, none had two", len(leaders))
}

// An old leader's late heartbeat must not be obeyed, and the reply must tell
// it about the newer term.
func TestStep5OldHeartbeat(t *testing.T) {
	kv := newCluster(t, 3).server(0)
	var reply AppendEntriesReply
	kv.AppendEntries(AppendEntriesArgs{Term: 100, Leader: 1}, &reply)
	kv.AppendEntries(AppendEntriesArgs{Term: 99, Leader: 2}, &reply)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.leader == 2 {
		t.Fatal("followed a leader from an old term")
	}
	if reply.Term < 100 {
		t.Fatalf("replied with term %d, want at least 100", reply.Term)
	}
}

// fakePeer stands in for another server, so a test can choose its answers.
type fakePeer struct {
	vote      func(RequestVoteArgs) RequestVoteReply
	heartbeat func(AppendEntriesArgs) AppendEntriesReply
}

func (f *fakePeer) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	*reply = f.vote(args)
	return nil
}

func (f *fakePeer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	*reply = f.heartbeat(args)
	return nil
}

// Votes from an old election must not make a server leader of a newer term.
func TestStep5LateVotes(t *testing.T) {
	servers := make(chan *KVServer, 1)
	asked := make(chan bool, 100)
	fake := &fakePeer{}
	fake.heartbeat = func(args AppendEntriesArgs) AppendEntriesReply {
		return AppendEntriesReply{Term: args.Term}
	}
	fake.vote = func(args RequestVoteArgs) RequestVoteReply {
		// before this vote arrives, the server hears of a much newer term
		kv := <-servers
		servers <- kv
		var reply AppendEntriesReply
		kv.AppendEntries(AppendEntriesArgs{Term: args.Term + 10, Leader: 1}, &reply)
		asked <- true
		return RequestVoteReply{Term: args.Term, Granted: true}
	}
	addr := serve(t, fake)
	kv := MakeKVServer([]string{"unused", addr, addr}, 0, t.TempDir())
	t.Cleanup(kv.Kill)
	servers <- kv
	<-asked
	for range 20 {
		kv.mu.Lock()
		r := kv.role
		kv.mu.Unlock()
		if r == leader {
			t.Fatal("became leader using votes from an older election")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A leader must step down as soon as any reply mentions a newer term.
func TestStep5LeaderStepsDown(t *testing.T) {
	var newer atomic.Int64
	fake := &fakePeer{
		vote: func(args RequestVoteArgs) RequestVoteReply {
			return RequestVoteReply{Term: args.Term, Granted: newer.Load() == 0}
		},
		heartbeat: func(args AppendEntriesArgs) AppendEntriesReply {
			newer.CompareAndSwap(0, int64(args.Term+10))
			return AppendEntriesReply{Term: int(newer.Load())}
		},
	}
	addr := serve(t, fake)
	kv := MakeKVServer([]string{"unused", addr, addr}, 0, t.TempDir())
	t.Cleanup(kv.Kill)
	for range 400 {
		kv.mu.Lock()
		term, r := kv.term, kv.role
		kv.mu.Unlock()
		if n := newer.Load(); n > 0 && term >= int(n) && r != leader {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the leader ignored a newer term")
}
