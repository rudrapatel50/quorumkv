/*
server_test.go

Each test starts real servers on localhost, breaks something, and checks
that no confirmed write is lost or applied twice.
*/

package main

import (
	"fmt"
	"maps"
	"net"
	"net/rpc"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// cluster is a group of servers that a test can kill and start again.
type cluster struct {
	t     *testing.T
	addrs []string
	dirs  []string

	mu  sync.Mutex
	kvs []*KVServer
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, kvs: make([]*KVServer, n)}
	var listeners []net.Listener
	for range n {
		l, err := net.Listen("tcp", "localhost:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		listeners = append(listeners, l)
		c.addrs = append(c.addrs, l.Addr().String())
		c.dirs = append(c.dirs, t.TempDir())
	}
	for i, l := range listeners {
		c.start(i)
		t.Cleanup(func() { c.kill(i) })
		go c.serve(i, l)
	}
	c.leader()
	return c
}

func (c *cluster) serve(i int, l net.Listener) {
	for {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		srv := rpc.NewServer()
		srv.RegisterName("KVServer", c.server(i))
		go srv.ServeConn(conn)
	}
}

func (c *cluster) server(i int) *KVServer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.kvs[i]
}

func (c *cluster) kill(i int) { c.server(i).Kill() }

func (c *cluster) start(i int) {
	kv := MakeKVServer(c.addrs, i, c.dirs[i])
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kvs[i] = kv
}

// findLeader returns -1 if there is no leader right now.
func (c *cluster) findLeader() int {
	best, bestTerm := -1, -1
	for i := range c.addrs {
		kv := c.server(i)
		kv.mu.Lock()
		if !kv.isDead() && kv.role == leader && kv.term > bestTerm {
			best, bestTerm = i, kv.term
		}
		kv.mu.Unlock()
	}
	return best
}

func (c *cluster) leader() int {
	c.t.Helper()
	waitFor(c.t, "a leader", func() bool { return c.findLeader() != -1 })
	return c.findLeader()
}

// data returns a copy of what server i holds.
func (c *cluster) data(i int) map[string]string {
	kv := c.server(i)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return maps.Clone(kv.data)
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for start := time.Now(); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatalf("waited 10 seconds for %s", what)
		}
	}
}

func wantValue(t *testing.T, ck *Clerk, key, want string) {
	t.Helper()
	if got := ck.Get(key); got != want {
		t.Fatalf("%s = %q, want %q", key, got, want)
	}
}

// trimOften makes snapshots happen all the time.
func trimOften(t *testing.T) {
	oldTrim, oldKeep := trimAfter, keepEntries
	trimAfter, keepEntries = 1000, 3
	t.Cleanup(func() { trimAfter, keepEntries = oldTrim, oldKeep })
}

func TestPutGetAppend(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.addrs)
	wantValue(t, ck, "x", "")
	ck.Put("x", "7")
	if old := ck.Append("x", "42"); old != "7" {
		t.Fatalf("Append returned %q, want the old value 7", old)
	}
	wantValue(t, ck, "x", "742")
}

// The same request sent again must not run again, even after a restart from
// a snapshot.
func TestRetryRunsOnce(t *testing.T) {
	trimOften(t)
	c := newCluster(t, 1)
	ck := MakeClerk(c.addrs)
	args := ClientArgs{Op: OpAppend, Key: "x", Value: "7", ClerkId: 1, Seq: 1}
	for range 3 {
		var reply ClientReply
		c.server(0).ClientRequest(args, &reply)
		if reply.Err != OK || reply.Value != "" {
			t.Fatalf("got %+v, want the first reply again", reply)
		}
		for i := range 30 {
			ck.Put("other", fmt.Sprint(i))
		}
		c.kill(0)
		c.start(0)
		c.leader()
	}
	wantValue(t, ck, "x", "7")
}

// A crash in the middle of a disk write leaves half a record at the end.
func TestHalfWrittenRecord(t *testing.T) {
	c := newCluster(t, 1)
	ck := MakeClerk(c.addrs)
	ck.Put("x", "7")
	c.kill(0)
	path := c.server(0).logPath()
	log, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(path, append(log, log[:20]...), 0o644)
	c.start(0)
	ck.Put("y", "8")
	c.kill(0)
	c.start(0)
	wantValue(t, ck, "x", "7")
	wantValue(t, ck, "y", "8")
}

func TestVotes(t *testing.T) {
	c := newCluster(t, 3)
	MakeClerk(c.addrs).Put("x", "7")
	waitFor(t, "server 0 to have x", func() bool { return c.data(0)["x"] == "7" })
	c.kill(1)
	c.kill(2)
	ask := func(term, candidate, lastIndex, lastTerm int) bool {
		var reply RequestVoteReply
		c.server(0).RequestVote(RequestVoteArgs{Term: term, Candidate: candidate, LastIndex: lastIndex, LastTerm: lastTerm}, &reply)
		return reply.Granted
	}
	if ask(1000, 1, 0, 0) {
		t.Fatal("voted for a server that is missing x")
	}
	if !ask(2000, 1, 100, 1999) {
		t.Fatal("did not vote for an up-to-date server")
	}
	c.kill(0)
	c.start(0)
	if ask(2000, 2, 100, 1999) {
		t.Fatal("voted twice in one term")
	}
}

func TestLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.addrs)
	ck.Put("x", "7")
	old := c.leader()
	c.kill(old)
	ck.Append("x", "42")
	wantValue(t, ck, "x", "742")

	c.start(old)
	waitFor(t, "the old leader to catch up", func() bool { return c.data(old)["x"] == "742" })
}

// One server out of three must not confirm anything on its own, and it must
// drop the unconfirmed write once the others have moved on.
func TestNoMajority(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	others := []int{(l + 1) % 3, (l + 2) % 3}
	for _, i := range others {
		c.kill(i)
	}
	var reply ClientReply
	c.server(l).ClientRequest(ClientArgs{Op: OpPut, Key: "x", Value: "7", ClerkId: 1, Seq: 1}, &reply)
	if reply.Err == OK {
		t.Fatal("confirmed a write without a majority")
	}

	c.kill(l)
	for _, i := range others {
		c.start(i)
	}
	MakeClerk(c.addrs).Put("y", "8")
	for _, i := range others {
		c.kill(i)
	}
	for i := range 3 {
		c.start(i)
	}
	waitFor(t, "the old leader to have only y", func() bool {
		return maps.Equal(c.data(l), map[string]string{"y": "8"})
	})
}

func TestEveryoneRestarts(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.addrs)
	ck.Put("x", "7")
	for i := range 3 {
		c.kill(i)
	}
	for i := range 3 {
		c.start(i)
	}
	wantValue(t, ck, "x", "7")
}

// x is only on servers a and b. Then a crashes and b loses its disk. If b
// voted now, server behind could win without having x.
func TestWipedDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := MakeClerk(c.addrs)
	a := c.leader()
	b, behind := (a+1)%3, (a+2)%3
	c.kill(behind)
	ck.Put("x", "7")
	c.kill(a)
	c.kill(b)
	c.dirs[b] = t.TempDir()
	c.start(b)
	c.start(behind)
	for range 200 {
		if c.findLeader() != -1 {
			t.Fatal("elected a leader that is missing x")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.start(a)
	wantValue(t, ck, "x", "7")
	waitFor(t, "the wiped server to catch up", func() bool { return c.data(b)["x"] == "7" })
}

// The server that was down needs entries the others have already deleted.
func TestSnapshot(t *testing.T) {
	trimOften(t)
	c := newCluster(t, 3)
	ck := MakeClerk(c.addrs)
	l := c.leader()
	down := (l + 1) % 3
	c.kill(down)
	want := ""
	for i := range 100 {
		ck.Append("x", fmt.Sprint(i, " "))
		want += fmt.Sprint(i, " ")
	}
	if info, err := os.Stat(c.server(l).logPath()); err != nil || info.Size() > 5000 {
		t.Fatalf("the log did not stay small: %v, %v", info, err)
	}
	c.start(down)
	waitFor(t, "the server to catch up", func() bool { return c.data(down)["x"] == want })
}

// Five clerks write while the leader keeps crashing.
func TestManyClerksAndCrashes(t *testing.T) {
	c := newCluster(t, 3)
	var wg sync.WaitGroup
	for id := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := MakeClerk(c.addrs)
			for i := range 100 {
				ck.Append(fmt.Sprint("clerk", id), fmt.Sprint(i, " "))
			}
		}()
	}
	for range 3 {
		time.Sleep(300 * time.Millisecond)
		l := c.leader()
		c.kill(l)
		time.Sleep(700 * time.Millisecond)
		c.start(l)
	}
	wg.Wait()

	var want strings.Builder
	for i := range 100 {
		fmt.Fprint(&want, i, " ")
	}
	for id := range 5 {
		wantValue(t, MakeClerk(c.addrs), fmt.Sprint("clerk", id), want.String())
	}
}
