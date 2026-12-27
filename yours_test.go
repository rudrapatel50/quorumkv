/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import (
	"errors"
	"fmt"
	"maps"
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
	for name, data := range map[string][]byte{"kv.log": log, "vote": []byte("50 -1\n")} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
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

// Cut the last record short in many places: every byte of its header, then
// every tenth byte. The server must start, keep the writes before it, and
// still be able to save new ones.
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
		if cut > good+recordHeader+1 && cut%10 != 0 && cut != len(log)-1 {
			continue
		}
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
	loss int        // percent of messages, and of replies, that get lost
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
	if g.lose() {
		return nil, errors.New("message lost")
	}
	return g.c.kvs[g.to], nil
}

// lose picks messages between servers to drop. The caller holds g.c.mu.
func (g *gate) lose() bool {
	return g.from != g.to && rand.IntN(100) < g.c.loss
}

// answered may lose the reply after the server has done the work.
func (g *gate) answered(err error) error {
	g.c.mu.Lock()
	defer g.c.mu.Unlock()
	if err == nil && g.lose() {
		return errors.New("reply lost")
	}
	return err
}

func (g *gate) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return g.answered(kv.RequestVote(args, reply))
}

func (g *gate) Status(args StatusArgs, reply *StatusReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return g.answered(kv.Status(args, reply))
}

func (g *gate) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return g.answered(kv.InstallSnapshot(args, reply))
}

func (g *gate) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return g.answered(kv.AppendEntries(args, reply))
}

func (g *gate) ClientRequest(args ClientArgs, reply *ClientReply) error {
	kv, err := g.server()
	if err != nil {
		return err
	}
	return kv.ClientRequest(args, reply)
}

// newCluster starts n servers and waits until all of them may vote.
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := startCluster(t, n)
	c.waitJoined(c.others()...)
	return c
}

// startCluster starts n servers on empty disks. Those in cut start cut off.
func startCluster(t *testing.T, n int, cut ...int) *cluster {
	t.Helper()
	c := &cluster{t: t, kvs: make([]*KVServer, n), cut: make([]bool, n)}
	c.mu.Lock() // the gates wait until every server exists
	defer c.mu.Unlock()
	for _, i := range cut {
		c.cut[i] = true
	}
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

func (c *cluster) isJoining(i int) bool {
	kv := c.server(i)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.joining != 0
}

func (c *cluster) waitJoined(servers ...int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for slices.ContainsFunc(servers, c.isJoining) {
		if time.Now().After(deadline) {
			c.t.Fatalf("servers %v did not all join within 10 seconds", servers)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// memberDir is a data directory of a server that has already joined.
func memberDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range map[string]string{"kv.log": "", "vote": "0 -1\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// loneServer is one member of a cluster of three whose other servers cannot
// be reached, so that a test can play their part.
func loneServer(t *testing.T) *KVServer {
	t.Helper()
	off := listen(t)
	off.Close()
	addr := off.Addr().String()
	kv := MakeKVServer([]string{addr, addr, addr}, 0, memberDir(t))
	t.Cleanup(kv.Kill)
	return kv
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
	kv := loneServer(t)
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
	kv := loneServer(t)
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
	kv := MakeKVServer([]string{"unused", addr, addr}, 0, memberDir(t))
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
	kv := MakeKVServer([]string{"unused", addr, addr}, 0, memberDir(t))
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

/*
Step 6: replication. A write counts once a majority has it, and every
server ends up with the same data.
*/

// waitSame waits until the listed servers hold exactly the same data.
func (c *cluster) waitSame(servers ...int) map[string]string {
	c.t.Helper()
	snapshot := func(i int) (map[string]string, int) {
		kv := c.server(i)
		kv.mu.Lock()
		defer kv.mu.Unlock()
		return maps.Clone(kv.data), kv.commit
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		want, commit := snapshot(servers[0])
		same := true
		for _, i := range servers[1:] {
			data, n := snapshot(i)
			same = same && n == commit && maps.Equal(data, want)
		}
		if same {
			return want
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("servers %v still differ after 10 seconds", servers)
	return nil
}

func mustHold(t *testing.T, data map[string]string, key, want string) {
	t.Helper()
	if data[key] != want {
		t.Fatalf("%q holds %q, want %q", key, data[key], want)
	}
}

func TestStep6CopiedEverywhere(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	ck.Put("x", "7")
	ck.Append("x", "42")
	mustHold(t, c.waitSame(0, 1, 2), "x", "742")
}

func TestStep6LeaderCrashKeepsData(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	ck.Put("x", "7")
	old, _ := c.waitLeader(0, 1, 2)
	c.server(old).Kill()
	if got := ck.Get("x"); got != "7" {
		t.Fatalf("after the leader crashed, Get = %q, want %q", got, "7")
	}
	ck.Append("x", "42") // the old leader misses this one
	c.restart(old)
	mustHold(t, c.waitSame(0, 1, 2), "x", "742")
}

// The new leader never saw the first request arrive, only its log entry. It
// must still give the same answer to a retry.
func TestStep6RetryAcrossLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	old, _ := c.waitLeader(0, 1, 2)
	send(t, c.server(old), 1, 1, OpPut, "x", "7")
	first := send(t, c.server(old), 1, 2, OpAppend, "x", "42")
	if want := (ClientReply{Err: OK, Value: "7"}); first != want {
		t.Fatalf("first try got %+v, want %+v", first, want)
	}
	c.server(old).Kill()
	next, _ := c.waitLeader(c.others(old)...)
	if retry := send(t, c.server(next), 1, 2, OpAppend, "x", "42"); retry != first {
		t.Fatalf("retry got %+v, want %+v", retry, first)
	}
	mustHold(t, c.waitSame(c.others(old)...), "x", "742")
}

// A leader that is cut off must not confirm anything, reads included, and
// what it accepted alone must never show up later.
func TestStep6LonelyLeader(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	ck.Put("x", "before")
	old, _ := c.waitLeader(0, 1, 2)
	c.setCut(old, true)
	if got := send(t, c.server(old), 50, 1, OpPut, "x", "lonely"); got.Err != ErrTimeout && got.Err != ErrWrongLeader {
		t.Fatalf("a leader without a majority replied %+v to a Put", got)
	}
	next, _ := c.waitLeader(c.others(old)...)
	if got := send(t, c.server(next), 51, 1, OpPut, "x", "after"); got.Err != OK {
		t.Fatalf("the new leader replied %+v to a Put", got)
	}
	if got := send(t, c.server(old), 52, 1, OpGet, "x", ""); got.Err != ErrTimeout && got.Err != ErrWrongLeader {
		t.Fatalf("a leader without a majority replied %+v to a Get", got)
	}
	c.setCut(old, false)
	c.waitLeader(0, 1, 2)
	ck.Append("x", "!")
	mustHold(t, c.waitSame(0, 1, 2), "x", "after!")
}

func TestStep6FollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	l, _ := c.waitLeader(0, 1, 2)
	down := c.others(l)[0]
	c.server(down).Kill()
	ck := MakeClerk(c.clerkAddrs())
	for i := range 100 {
		ck.Append("x", fmt.Sprintf("%d ", i))
	}
	c.restart(down)
	checkAppends(t, ck, "x", 100)
	c.waitSame(0, 1, 2)
}

func TestStep6TwoCrashesInFive(t *testing.T) {
	c := newCluster(t, 5)
	ck := MakeClerk(c.clerkAddrs())
	alive := c.others()
	for _, v := range []string{"a", "b"} {
		ck.Append("x", v)
		l, _ := c.waitLeader(alive...)
		c.server(l).Kill()
		alive = slices.DeleteFunc(alive, func(i int) bool { return i == l })
	}
	ck.Append("x", "c")
	mustHold(t, c.waitSame(alive...), "x", "abc")
}

func TestStep6EveryoneRestarts(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	for i := range 20 {
		ck.Append("x", fmt.Sprintf("%d ", i))
	}
	for i := range 3 {
		c.server(i).Kill()
	}
	for i := range 3 {
		c.restart(i)
	}
	checkAppends(t, ck, "x", 20)
	c.waitSame(0, 1, 2)
}

func TestStep6ThousandWrites(t *testing.T) {
	c := newCluster(t, 3)
	const clerks, each = 8, 125
	var wg sync.WaitGroup
	for i := range clerks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := MakeClerk(c.clerkAddrs())
			for j := range each {
				ck.Append("x", fmt.Sprintf("%d:%d ", i, j))
			}
		}()
	}
	wg.Wait()
	checkAppends(t, MakeClerk(c.clerkAddrs()), "x", clerks*each)
	c.waitSame(0, 1, 2)
}

// A server must not vote for a candidate that is missing its entries.
func TestStep6VoteNeedsFullLog(t *testing.T) {
	kv := loneServer(t)
	give(t, kv, 100, 0, 0, 0, entry(99, "a"), entry(100, "b"))
	for i, tc := range []struct {
		lastIndex, lastTerm int
		want                bool
	}{
		{0, 0, false},  // has nothing
		{1, 99, false}, // is missing b
		{9, 99, false}, // longer, but its last entry is older
		{2, 100, true},
		{1, 101, true}, // shorter, but its last entry is newer
	} {
		var reply RequestVoteReply
		args := RequestVoteArgs{Term: 1000 * (i + 1), Candidate: 1, LastIndex: tc.lastIndex, LastTerm: tc.lastTerm}
		if err := kv.RequestVote(args, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Granted != tc.want {
			t.Fatalf("candidate with last entry %d in term %d: granted=%v, want %v",
				tc.lastIndex, tc.lastTerm, reply.Granted, tc.want)
		}
	}
}

func entry(term int, key string) Entry {
	return Entry{Term: term, Args: ClientArgs{Op: OpPut, Key: key, ClerkId: 1, Seq: 1}}
}

// give plays the leader and sends entries to kv.
func give(t *testing.T, kv *KVServer, term, prevIndex, prevTerm, commit int, entries ...Entry) AppendEntriesReply {
	t.Helper()
	args := AppendEntriesArgs{Term: term, Leader: 1, PrevIndex: prevIndex, PrevTerm: prevTerm, Entries: entries, Commit: commit}
	var reply AppendEntriesReply
	if err := kv.AppendEntries(args, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func wantLog(t *testing.T, kv *KVServer, keys ...string) {
	t.Helper()
	kv.mu.Lock()
	defer kv.mu.Unlock()
	var got []string
	for _, e := range kv.entries[1:] {
		got = append(got, e.Args.Key)
	}
	if !slices.Equal(got, keys) {
		t.Fatalf("log holds %q, want %q", got, keys)
	}
}

func TestStep6LogRepair(t *testing.T) {
	// each step uses a much newer term, so no election can get in the way
	kv := loneServer(t)
	a, b, d := entry(100, "a"), entry(100, "b"), entry(100, "d")
	give(t, kv, 100, 0, 0, 0, a, b, d)

	// an old copy of a shorter message must not remove anything
	give(t, kv, 100, 0, 0, 0, a)
	wantLog(t, kv, "a", "b", "d")

	// entries must not be added after a gap or after the wrong entry
	if r := give(t, kv, 1000, 9, 1000, 0, entry(1000, "z")); r.Success || r.RetryFrom != 4 {
		t.Fatalf("gap: got %+v, want a retry from 4", r)
	}
	if r := give(t, kv, 2000, 3, 2000, 0, entry(2000, "z")); r.Success || r.RetryFrom != 1 {
		t.Fatalf("wrong entry: got %+v, want a retry from 1", r)
	}
	wantLog(t, kv, "a", "b", "d")

	// a new leader replaces what disagrees, and that survives a restart
	give(t, kv, 3000, 1, 100, 0, entry(3000, "B"))
	wantLog(t, kv, "a", "B")
	kv = restart(t, kv)
	wantLog(t, kv, "a", "B")
}

// The leader may have committed further than this message proves we match.
func TestStep6CommitOnlyWhatMatches(t *testing.T) {
	kv := loneServer(t)
	give(t, kv, 100, 0, 0, 0, entry(100, "a"), entry(100, "b"))
	give(t, kv, 200, 1, 100, 2) // only covers entry 1; our entry 2 may be wrong
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.commit != 1 {
		t.Fatalf("committed up to %d, want 1", kv.commit)
	}
}

// A retry can end up in the log twice. The second copy must do nothing.
func TestStep6DuplicateInLog(t *testing.T) {
	kv := loneServer(t)
	e := Entry{Term: 100, Args: ClientArgs{Op: OpAppend, Key: "x", Value: "a", ClerkId: 1, Seq: 1}}
	give(t, kv, 100, 0, 0, 2, e, e)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	mustHold(t, kv.data, "x", "a")
}

// Section 5.4.2 of the Raft paper: an entry from an older term is not safe
// just because a majority has it. It commits along with one from our own term.
func TestStep6OldTermIsNotCommitted(t *testing.T) {
	kv := loneServer(t)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.term, kv.role, kv.commit = 1000, leader, 0
	kv.entries = []Entry{{}, entry(500, "old")}
	kv.match = []int{1, 1, 0}
	kv.advanceCommit()
	if kv.commit != 0 {
		t.Fatal("committed an entry from an older term by counting copies")
	}
	kv.entries = append(kv.entries, entry(1000, "new"))
	kv.match = []int{2, 1, 0} // the new one is on one server only
	kv.advanceCommit()
	if kv.commit != 0 {
		t.Fatalf("committed up to %d without a majority", kv.commit)
	}
	kv.match = []int{2, 2, 0}
	kv.advanceCommit()
	if kv.commit != 2 {
		t.Fatalf("committed up to %d, want 2", kv.commit)
	}
	kv.role = follower
}

// A leader can crash after confirming a write but before the others learn
// that it is committed. The next leader must finish the job by itself, even
// if no new request ever arrives.
func TestStep6NewLeaderFinishesOldWrites(t *testing.T) {
	c := newCluster(t, 3)
	old, _ := c.waitLeader(0, 1, 2)
	if got := send(t, c.server(old), 1, 1, OpPut, "x", "7"); got.Err != OK {
		t.Fatalf("Put got %+v", got)
	}
	c.server(old).Kill()
	rest := c.others(old)
	for range 1000 {
		done := 0
		for _, i := range rest {
			kv := c.server(i)
			kv.mu.Lock()
			if kv.data["x"] == "7" {
				done++
			}
			kv.mu.Unlock()
		}
		if done == len(rest) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("a confirmed write was never applied after the leader crashed")
}

// event is one finished operation on an append-only key. before and after
// are the lengths of the value on each side of it.
type event struct {
	start, end    time.Time
	before, after int
}

// Clerks read and append while messages get lost and leaders crash or are cut
// off. Then we check that the whole history is linearizable. On a key that
// only grows, that comes down to two rules:
//  1. every result is a prefix of the final value
//  2. if one operation ended before another began, the later one saw it
func TestStep6Chaos(t *testing.T) { chaos(t, false) }

func chaos(t *testing.T, wipe bool) {
	const n, clerks, rounds = 5, 4, 5
	c := newCluster(t, n)
	c.waitLeader(c.others()...)
	c.mu.Lock()
	c.loss = 5
	c.mu.Unlock()

	var mu sync.Mutex
	var events []event
	var results []string
	var appends atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := range clerks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := MakeClerk(c.clerkAddrs())
			for j := 0; !stop.Load(); j++ {
				e := event{start: time.Now()}
				var result string
				if j%3 == 2 {
					result = ck.Get("x")
					e.before, e.after = len(result), len(result)
				} else {
					piece := fmt.Sprintf("%d:%d ", i, j)
					old := ck.Append("x", piece)
					appends.Add(1)
					result = old + piece
					e.before, e.after = len(old), len(result)
				}
				e.end = time.Now()
				mu.Lock()
				events = append(events, e)
				results = append(results, result)
				mu.Unlock()
			}
		}()
	}

	for range rounds {
		time.Sleep(300 * time.Millisecond)
		bad := []int{rand.IntN(n)}
		for i := range n { // the current leader, if there is one, and one more
			if _, r, _, _ := c.state(i); r == leader && i != bad[0] {
				bad = append(bad, i)
				break
			}
		}
		for _, i := range bad {
			if rand.IntN(2) == 0 {
				c.server(i).Kill()
			} else {
				c.setCut(i, true)
			}
		}
		if wipe { // one of them also loses its disk
			c.wipe(bad[rand.IntN(len(bad))])
		}
		time.Sleep(900 * time.Millisecond)
		for _, i := range bad {
			c.setCut(i, false)
			if c.server(i).isDead() {
				c.restart(i)
			}
		}
		c.waitJoined(c.others()...) // never wipe two at once
	}
	stop.Store(true)
	wg.Wait()
	c.mu.Lock()
	c.loss = 0
	c.mu.Unlock()

	ck := MakeClerk(c.clerkAddrs())
	checkAppends(t, ck, "x", int(appends.Load()))
	final := ck.Get("x")
	for _, result := range results {
		if !strings.HasPrefix(final, result) {
			t.Fatalf("an operation saw a value that is not part of the final history")
		}
	}
	for _, a := range events {
		for _, b := range events {
			if a.end.Before(b.start) && b.before < a.after {
				t.Fatalf("an operation missed one that had already finished: saw length %d, want at least %d", b.before, a.after)
			}
		}
	}
	c.waitSame(c.others()...)
	if len(events) < 20 {
		t.Fatalf("only %d operations finished, so this tested too little", len(events))
	}
	t.Logf("%d operations, all linearizable, log trimmed up to %d", len(events), logBase(c.server(0)))
}

/*
Step 7: failures. A server that lost its disk must catch up before it may
vote, and a leader that lost its majority must stop leading.
*/

// wipe replaces a server with one that starts on an empty disk.
func (c *cluster) wipe(i int) {
	old := c.server(i)
	old.Kill()
	next := MakeKVServer(old.peers, old.me, c.t.TempDir())
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kvs[i] = next
}

// The rejoined server must be a real member: able to replace another one.
func TestStep7WipedServerRejoins(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	ck.Put("x", "7")
	l, _ := c.waitLeader(0, 1, 2)
	wiped := c.others(l)[0]
	c.wipe(wiped)
	c.waitJoined(wiped)
	mustHold(t, c.waitSame(0, 1, 2), "x", "7")

	c.server(l).Kill()
	if old := ck.Append("x", "42"); old != "7" {
		t.Fatalf("Append returned %q, want %q", old, "7")
	}
}

// The dangerous case. x is on servers A and B only. A crashes, and B loses
// its disk. Server C never saw x. If B voted for C, x would be gone.
func TestStep7WipedServerDoesNotVote(t *testing.T) {
	c := newCluster(t, 3)
	a, _ := c.waitLeader(0, 1, 2)
	b, behind := c.others(a)[0], c.others(a)[1]
	c.setCut(behind, true)
	if got := send(t, c.server(a), 1, 1, OpPut, "x", "7"); got.Err != OK {
		t.Fatalf("Put got %+v", got)
	}
	c.server(a).Kill()
	c.wipe(b)
	c.setCut(behind, false)
	for range 200 {
		for _, i := range []int{b, behind} {
			if _, r, _, _ := c.state(i); r == leader {
				t.Fatal("elected a leader that is missing a confirmed write")
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.restart(a)
	if got := MakeClerk(c.clerkAddrs()).Get("x"); got != "7" {
		t.Fatalf("Get = %q, want %q", got, "7")
	}
	c.waitJoined(b)
	mustHold(t, c.waitSame(0, 1, 2), "x", "7")
}

// joiningServer is alone, on an empty disk, and past its first short wait.
func joiningServer(t *testing.T) *KVServer {
	t.Helper()
	off := listen(t)
	off.Close()
	addr := off.Addr().String()
	kv := MakeKVServer([]string{addr, addr, addr}, 0, t.TempDir())
	t.Cleanup(kv.Kill)
	time.Sleep(joinWait + 10*time.Millisecond)
	return kv
}

func joinNumber(kv *KVServer) uint64 {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.joining
}

func TestStep7JoinNeedsProof(t *testing.T) {
	kv := joiningServer(t)
	if askVote(t, kv, 100, 1) {
		t.Fatal("voted with an empty disk")
	}

	// Being sent committed entries proves nothing: the leader may be an old one.
	if r := give(t, kv, 100, 0, 0, 1, entry(100, "a")); !r.Success || r.Joining == 0 {
		t.Fatalf("got %+v, want success but still joining", r)
	}

	// A crash halfway must not make it look like a normal member, and an
	// entry for the join it was doing before the crash does not count.
	oldNumber := joinNumber(kv)
	kv = restart(t, kv)
	time.Sleep(joinWait + 10*time.Millisecond)
	if joinNumber(kv) == 0 || askVote(t, kv, 200, 1) {
		t.Fatal("forgot that it was still joining after a restart")
	}
	join := func(number uint64) Entry {
		return Entry{Term: 100, Args: ClientArgs{Op: opJoin, ClerkId: ClerkId(number)}}
	}
	if r := give(t, kv, 100, 1, 100, 2, join(oldNumber)); r.Joining == 0 {
		t.Fatal("joined using the entry of an earlier join")
	}

	// Its own entry counts, but only once that is committed.
	number := joinNumber(kv)
	if r := give(t, kv, 100, 2, 100, 2, join(number)); r.Joining == 0 {
		t.Fatal("joined before its entry was committed")
	}
	if r := give(t, kv, 100, 3, 100, 3); !r.Success || r.Joining != 0 {
		t.Fatalf("got %+v, want a finished join", r)
	}
	var reply RequestVoteReply
	kv.RequestVote(RequestVoteArgs{Term: 100, Candidate: 2, LastIndex: 9, LastTerm: 100}, &reply)
	if reply.Granted {
		t.Fatal("voted in a term where it may have voted before")
	}
	kv.RequestVote(RequestVoteArgs{Term: 1000, Candidate: 2, LastIndex: 9, LastTerm: 100}, &reply)
	if !reply.Granted {
		t.Fatal("cannot vote even after joining")
	}
}

// Copies on a joining server do not count toward a majority.
func TestStep7JoiningCopiesDoNotCount(t *testing.T) {
	good := &fakePeer{ // votes, but its copies do not count
		vote: func(args RequestVoteArgs) RequestVoteReply {
			return RequestVoteReply{Term: args.Term, Granted: true}
		},
		heartbeat: func(args AppendEntriesArgs) AppendEntriesReply {
			return AppendEntriesReply{Term: args.Term, Success: true, Joining: 5}
		},
	}
	addr := serve(t, good)
	kv := MakeKVServer([]string{"unused", addr, addr}, 0, memberDir(t))
	t.Cleanup(kv.Kill)
	for range 1000 {
		if kv.mu.Lock(); kv.role == leader {
			kv.mu.Unlock()
			break
		}
		kv.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	if got := send(t, kv, 1, 1, OpPut, "x", "7"); got.Err != ErrTimeout {
		t.Fatalf("got %+v, want a timeout", got)
	}
}

// Two empty servers out of three cannot know whether the third has data.
func TestStep7NewClusterNeedsEveryone(t *testing.T) {
	c := startCluster(t, 3, 2)
	for range 100 {
		for i := range 3 {
			if !c.isJoining(i) {
				t.Fatalf("server %d joined without hearing from everyone", i)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.setCut(2, false)
	c.waitLeader(0, 1, 2)
}

func TestStep7LogFileMissing(t *testing.T) {
	kv := loneServer(t)
	kv.Kill()
	if err := os.Remove(kv.logPath()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("started even though its log was deleted")
		}
	}()
	restart(t, kv)
}

func TestStep7CutOffLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3)
	l, _ := c.waitLeader(0, 1, 2)
	c.setCut(l, true)
	for start := time.Now(); ; time.Sleep(5 * time.Millisecond) {
		if _, r, _, _ := c.state(l); r != leader {
			break
		}
		if time.Since(start) > 3*time.Second {
			t.Fatal("still leading 3 seconds after losing the majority")
		}
	}
	start := time.Now()
	got := send(t, c.server(l), 1, 1, OpPut, "x", "7")
	if got.Err != ErrWrongLeader || time.Since(start) > requestTimeout/2 {
		t.Fatalf("got %+v after %v, want a quick %q", got, time.Since(start), ErrWrongLeader)
	}
}

// Like step 6, but every round one server also loses its disk.
func TestStep7ChaosWithWipes(t *testing.T) { chaos(t, true) }

/*
Step 8: snapshots. The log must stay small, and nothing may get lost when
old entries are dropped.
*/

// trimOften makes snapshots happen all the time. Call it before starting servers.
func trimOften(t *testing.T) {
	oldAfter, oldKeep := trimAfter, keepEntries
	trimAfter, keepEntries = 1000, 3
	t.Cleanup(func() { trimAfter, keepEntries = oldAfter, oldKeep })
}

func logBase(kv *KVServer) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.base
}

// Ten thousand writes, sent in batches so that this does not take a minute.
func TestStep8LogStaysSmall(t *testing.T) {
	kv := loneServer(t)
	const total, batch = 10000, 50
	largest := 0
	for n := 0; n < total; n += batch {
		var entries []Entry
		for i := n + 1; i <= n+batch; i++ {
			entries = append(entries, Entry{Term: 100, Args: ClientArgs{
				Op: OpPut, Key: fmt.Sprint(i % 100), Value: fmt.Sprint(i), ClerkId: 1, Seq: Seq(i)}})
		}
		prevTerm := 100
		if n == 0 {
			prevTerm = 0
		}
		if r := give(t, kv, 100, n, prevTerm, n+batch, entries...); !r.Success {
			t.Fatalf("batch at %d failed: %+v", n, r)
		}
		largest = max(largest, len(readLog(t, kv)))
	}
	if limit := 3 * trimAfter / 2; largest > limit {
		t.Fatalf("the log file reached %d bytes, want at most %d", largest, limit)
	}
	kv.mu.Lock()
	inMemory, commit := len(kv.entries), kv.commit
	kv.mu.Unlock()
	if commit != total || inMemory > total/2 {
		t.Fatalf("committed %d entries and still hold %d", commit, inMemory)
	}
	kv = restart(t, kv)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.base == 0 || kv.commit < kv.base {
		t.Fatalf("did not restart from a snapshot: base %d, commit %d", kv.base, kv.commit)
	}
	t.Logf("largest log file: %d bytes", largest)
}

// The retry table must survive in the snapshot, or a retry would count twice.
func TestStep8RestartFromSnapshot(t *testing.T) {
	trimOften(t)
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	first := send(t, kv, 1, 2, OpAppend, "x", "42")
	for i := range 40 {
		send(t, kv, 2, Seq(i+1), OpPut, "y", fmt.Sprint(i))
	}
	for range 2 {
		kv = restart(t, kv)
		if logBase(kv) < 3 {
			t.Fatal("the first writes are still in the log, so this tested nothing")
		}
		if retry := send(t, kv, 1, 2, OpAppend, "x", "42"); retry != first {
			t.Fatalf("retry got %+v, want %+v", retry, first)
		}
		wantKey(t, kv, "x", "742")
		wantKey(t, kv, "y", "39")
	}
}

// A crash while trimming leaves a half-written new file next to the old one.
func TestStep8CrashWhileTrimming(t *testing.T) {
	kv := newServer(t)
	send(t, kv, 1, 1, OpPut, "x", "7")
	if err := os.WriteFile(kv.logPath()+".tmp", []byte("half a snaps"), 0o644); err != nil {
		t.Fatal(err)
	}
	kv = restart(t, kv)
	wantKey(t, kv, "x", "7")
}

// The follower needs entries that everyone else has dropped. The big value
// makes the snapshot take several pieces.
func TestStep8FarBehindFollower(t *testing.T) {
	trimOften(t)
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	ck.Put("x", "7")
	l, _ := c.waitLeader(0, 1, 2)
	down := c.others(l)[0]
	c.waitSame(0, 1, 2)
	c.server(down).Kill()
	big := strings.Repeat("0123456789", 100_000)
	for i := range 60 {
		ck.Append("x", fmt.Sprint(i%10))
	}
	ck.Put("big", big) // last: a big snapshot makes the next trim wait longer
	c.server(down).mu.Lock()
	had, _ := c.server(down).lastEntry()
	c.server(down).mu.Unlock()
	c.restart(down)
	data := c.waitSame(0, 1, 2)
	if data["big"] != big || len(data["x"]) != 61 {
		t.Fatalf("wrong data: big has %d bytes, x has %d", len(data["big"]), len(data["x"]))
	}
	if base := logBase(c.server(l)); base <= had {
		t.Fatalf("the leader still had every entry (base %d, follower had %d), so this tested nothing", base, had)
	}
	// it must be able to lead with what it got
	c.server(c.others(down)[0]).Kill()
	if got := ck.Get("big"); got != big {
		t.Fatal("lost the big value after a crash")
	}
}

func TestStep8WipedServerGetsSnapshot(t *testing.T) {
	trimOften(t)
	c := newCluster(t, 3)
	ck := MakeClerk(c.clerkAddrs())
	for i := range 40 {
		ck.Append("x", fmt.Sprintf("%d ", i))
	}
	l, _ := c.waitLeader(0, 1, 2)
	wiped := c.others(l)[0]
	c.wipe(wiped)
	c.waitJoined(wiped)
	c.waitSame(0, 1, 2)
	if logBase(c.server(wiped)) == 0 {
		t.Fatal("it did not get a snapshot, so this tested nothing")
	}
	checkAppends(t, ck, "x", 40)
}

// install plays the leader and sends a snapshot in pieces of the given size.
func install(t *testing.T, kv *KVServer, term, pieceSize int, snap Snapshot) InstallSnapshotReply {
	t.Helper()
	record, err := encodeRecord(logRecord{Snapshot: &snap})
	if err != nil {
		t.Fatal(err)
	}
	var reply InstallSnapshotReply
	for offset := 0; offset < len(record); offset += pieceSize {
		end := min(offset+pieceSize, len(record))
		reply = InstallSnapshotReply{}
		args := InstallSnapshotArgs{Term: term, Leader: 1, Index: snap.Index, Offset: offset, Piece: record[offset:end], Last: end == len(record)}
		if err := kv.InstallSnapshot(args, &reply); err != nil {
			t.Fatal(err)
		}
	}
	return reply
}

func TestStep8InstallSnapshot(t *testing.T) {
	kv := loneServer(t)
	give(t, kv, 100, 0, 0, 1, entry(100, "a"), entry(100, "b"), entry(100, "c"))

	// b and c agree with the snapshot, so c must stay in the log
	snap := Snapshot{Index: 2, Term: 100, Data: map[string]string{"from": "snapshot"}}
	if r := install(t, kv, 1000, 10, snap); !r.Installed {
		t.Fatalf("got %+v, want it installed", r)
	}
	wantLog(t, kv, "c")

	// an older one must not take us back
	if r := install(t, kv, 1000, 1000, Snapshot{Index: 1, Term: 100}); !r.Installed {
		t.Fatalf("got %+v for an old snapshot, want installed", r)
	}
	check := func(want string) {
		t.Helper()
		kv.mu.Lock()
		defer kv.mu.Unlock()
		mustHold(t, kv.data, "from", want)
	}
	check("snapshot")

	// our entry 3 is from another term than the snapshot says, so it goes,
	// and so does everything after it
	give(t, kv, 1000, 3, 100, 2, entry(1000, "d"))
	wantLog(t, kv, "c", "d")
	install(t, kv, 2000, 1000, Snapshot{Index: 3, Term: 1500, Data: map[string]string{"from": "second"}})
	wantLog(t, kv)
	check("second")
	kv = restart(t, kv)
	wantLog(t, kv)
	check("second")

	// new entries go right after it, and old copies of messages do no harm
	if r := give(t, kv, 3000, 3, 1500, 3, entry(3000, "e")); !r.Success {
		t.Fatalf("got %+v right after the snapshot", r)
	}
	if r := give(t, kv, 3000, 0, 0, 3, entry(100, "a"), entry(100, "b")); !r.Success {
		t.Fatalf("got %+v for entries that were trimmed", r)
	}
	if r := give(t, kv, 3000, 1, 100, 3, entry(100, "b"), entry(1500, "?"), entry(3000, "e"), entry(3000, "f")); !r.Success {
		t.Fatalf("got %+v for entries that were partly trimmed", r)
	}
	wantLog(t, kv, "e", "f")
}

func TestStep8PiecesMustFit(t *testing.T) {
	kv := loneServer(t)
	encode := func(value string) []byte {
		b, err := encodeRecord(logRecord{Snapshot: &Snapshot{Index: 5, Term: 100, Data: map[string]string{"x": value}}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	piece := func(offset int, b []byte, last bool) InstallSnapshotReply {
		var reply InstallSnapshotReply
		kv.InstallSnapshot(InstallSnapshotArgs{Term: 100, Leader: 1, Index: 5, Offset: offset, Piece: b, Last: last}, &reply)
		return reply
	}
	one, two := encode("one"), encode("two")
	piece(0, one[:20], false)
	if r := piece(30, one[30:40], false); !r.Restart {
		t.Fatalf("missing piece: got %+v, want a restart right away", r)
	}
	piece(0, one[:20], false)
	if r := piece(30, one[30:], true); !r.Restart {
		t.Fatalf("missing piece: got %+v, want a restart", r)
	}
	piece(0, one[:20], false)
	if r := piece(20, two[20:], true); !r.Restart {
		t.Fatalf("mixed pieces: got %+v, want a restart", r)
	}
	if n := kv.CommitCount(); n != 0 {
		t.Fatalf("used a broken snapshot, commit is %d", n)
	}
}

// The entry that lets a wiped server vote again can be inside a snapshot.
func TestStep8JoinInsideSnapshot(t *testing.T) {
	kv := joiningServer(t)
	snap := Snapshot{Index: 5, Term: 100, Joined: map[string]uint64{"0": 12345}}
	if r := install(t, kv, 100, 1000, snap); !r.Installed || r.Joining == 0 {
		t.Fatalf("got %+v, want installed but still joining", r)
	}
	snap.Index, snap.Joined = 6, map[string]uint64{"0": joinNumber(kv)}
	if r := install(t, kv, 100, 1000, snap); !r.Installed || r.Joining != 0 {
		t.Fatalf("got %+v, want a finished join", r)
	}
}

// Crashes, cuts, wiped disks and lost messages, with constant snapshots.
func TestStep8Chaos(t *testing.T) {
	trimOften(t)
	chaos(t, true)
}
