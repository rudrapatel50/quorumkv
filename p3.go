/*
p3.go

This is the only file you edit (plus yours_test.go for your own
tests). Add any helper types, fields, server to server RPC structs,
or package level variables you need. Do not change the signatures of
exported functions.

The skeleton below fixes only the client facing API and the
lifecycle (MakeKVServer, MakeClerk, Kill). The replication protocol
is your design.
*/

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// lastRequest is the newest request handled for one clerk.
type lastRequest struct {
	Seq   Seq
	Reply ClientReply
}

/*
KVServer is one server in the cluster. peers is the full list of
server RPC addresses including this one, and me is this server's
index into peers. dataDir is a directory on local disk you own; use
it for any persistent state your design needs (log, hard state,
snapshots, whatever).

A crashed server is "restarted" by throwing this object away and
constructing a new one with the same dataDir and the same peers
list.
*/
type KVServer struct {
	mu      sync.Mutex
	peers   []string
	me      int
	dataDir string
	dead    int32

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
	data  map[string]string
	dedup map[ClerkId]lastRequest
	log   *os.File // every write we have accepted, oldest first

	// saved to disk before anyone hears about a change
	term     int // the newest election round we know of
	votedFor int // who got our vote this term, or nobody

	role       role
	leader     int       // who leads this term, or nobody if unknown
	electionAt time.Time // start an election if nothing is heard by then
	links      []link    // connections to the other servers
}

type role int

const (
	follower role = iota
	candidate
	leader
)

const nobody = -1

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	kv := &KVServer{
		peers:   peers,
		me:      me,
		dataDir: dataDir,
		data:    map[string]string{},
		dedup:   map[ClerkId]lastRequest{},
		leader:  nobody,
		links:   make([]link, len(peers)),
	}
	if err := kv.openLog(); err != nil {
		panic(fmt.Sprintf("cannot load data from %s: %v", dataDir, err))
	}
	if err := kv.loadVote(); err != nil {
		panic(fmt.Sprintf("cannot load vote from %s: %v", dataDir, err))
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.resetElectionTimer()
	if len(peers) == 1 {
		kv.startElection() // nobody else to wait for
	}
	go kv.watchLeader()
	return kv
}

/*
Elections, from the Raft paper (Ongaro and Ousterhout, 2014).

Time is split into numbered terms. A server that stops hearing from a
leader starts a new term and asks everyone for a vote. A majority wins.
Each server votes once per term, and any two majorities share a server,
so a term can never have two leaders.
*/
const (
	heartbeatEvery  = 100 * time.Millisecond
	electionTimeout = 300 * time.Millisecond // the shortest wait; the longest is double
	peerTimeout     = 150 * time.Millisecond
)

var errKilled = errors.New("server was killed")

type RequestVoteArgs struct {
	Term      int
	Candidate int
}

type RequestVoteReply struct {
	Term    int
	Granted bool
}

// AppendEntries will carry log entries later. For now it is only a heartbeat.
type AppendEntriesArgs struct {
	Term   int
	Leader int
}

type AppendEntriesReply struct {
	Term int
}

func majority(n int) int {
	return n/2 + 1
}

// The wait is random so that servers rarely start elections together and
// split the votes. The caller holds kv.mu.
func (kv *KVServer) resetElectionTimer() {
	kv.electionAt = time.Now().Add(electionTimeout + mrand.N(electionTimeout))
}

// watchLeader starts an election whenever the leader has been quiet too long.
func (kv *KVServer) watchLeader() {
	for {
		time.Sleep(10 * time.Millisecond)
		kv.mu.Lock()
		if kv.isDead() {
			kv.mu.Unlock()
			return
		}
		if kv.role != leader && time.Now().After(kv.electionAt) {
			kv.startElection()
		}
		kv.mu.Unlock()
	}
}

// startElection votes for itself and asks everyone else. The caller holds kv.mu.
func (kv *KVServer) startElection() {
	kv.term++
	kv.role = candidate
	kv.leader = nobody
	kv.votedFor = kv.me
	kv.saveVote()
	kv.resetElectionTimer()

	args := RequestVoteArgs{Term: kv.term, Candidate: kv.me}
	votes := 1
	if votes >= majority(len(kv.peers)) {
		kv.becomeLeader()
	}
	for i := range kv.peers {
		if i == kv.me {
			continue
		}
		go func() {
			var reply RequestVoteReply
			if !kv.callPeer(i, "KVServer.RequestVote", args, &reply) {
				return
			}
			kv.mu.Lock()
			defer kv.mu.Unlock()
			if kv.isDead() {
				return
			}
			if reply.Term > kv.term {
				kv.stepDown(reply.Term)
			}
			// the answer may be late, so check that this election is still on
			if !reply.Granted || kv.role != candidate || kv.term != args.Term {
				return
			}
			votes++
			if votes >= majority(len(kv.peers)) {
				kv.becomeLeader()
			}
		}()
	}
}

// The caller holds kv.mu.
func (kv *KVServer) becomeLeader() {
	kv.role = leader
	kv.leader = kv.me
	kv.announce("I am the leader")
	for i := range kv.peers {
		if i != kv.me {
			go kv.sendHeartbeats(i, kv.term)
		}
	}
}

// stepDown joins a newer term as a follower. The caller holds kv.mu.
func (kv *KVServer) stepDown(term int) {
	if kv.role == leader {
		kv.announce("no longer the leader")
	}
	kv.term = term
	kv.votedFor = nobody
	kv.role = follower
	kv.leader = nobody
	kv.saveVote()
}

// sendHeartbeats tells one server we are alive for as long as we lead this term.
func (kv *KVServer) sendHeartbeats(peer, term int) {
	for {
		kv.mu.Lock()
		leading := !kv.isDead() && kv.role == leader && kv.term == term
		kv.mu.Unlock()
		if !leading {
			return
		}

		var reply AppendEntriesReply
		args := AppendEntriesArgs{Term: term, Leader: kv.me}
		if kv.callPeer(peer, "KVServer.AppendEntries", args, &reply) {
			kv.mu.Lock()
			if !kv.isDead() && reply.Term > kv.term {
				kv.stepDown(reply.Term)
			}
			kv.mu.Unlock()
		}
		time.Sleep(heartbeatEvery)
	}
}

// RequestVote is called by a candidate that wants our vote.
func (kv *KVServer) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return errKilled
	}
	if args.Term > kv.term {
		kv.stepDown(args.Term)
	}
	reply.Term = kv.term
	if args.Term < kv.term {
		return nil // an old election
	}
	if kv.votedFor != nobody && kv.votedFor != args.Candidate {
		return nil // our vote this term is taken
	}
	kv.votedFor = args.Candidate
	kv.saveVote()
	kv.resetElectionTimer()
	reply.Granted = true
	return nil
}

// AppendEntries is called by the leader to show it is still alive.
func (kv *KVServer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return errKilled
	}
	if args.Term > kv.term {
		kv.stepDown(args.Term)
	}
	reply.Term = kv.term
	if args.Term < kv.term {
		return nil // an old leader; our term in the reply makes it step down
	}
	kv.role = follower // a candidate that lost gives up here
	kv.leader = args.Leader
	kv.resetElectionTimer()
	return nil
}

func (kv *KVServer) votePath() string {
	return filepath.Join(kv.dataDir, "vote")
}

// saveVote stores the term and vote. If a restart forgot them, a server
// could vote twice in one term and elect two leaders. The caller holds kv.mu.
func (kv *KVServer) saveVote() {
	text := fmt.Sprintf("%d %d\n", kv.term, kv.votedFor)
	if err := replaceFile(kv.votePath(), []byte(text)); err != nil {
		panic(fmt.Sprintf("cannot save vote: %v", err))
	}
}

func (kv *KVServer) loadVote() error {
	kv.votedFor = nobody
	text, err := os.ReadFile(kv.votePath())
	if os.IsNotExist(err) {
		return nil // a new server
	}
	if err != nil {
		return err
	}
	_, err = fmt.Sscan(string(text), &kv.term, &kv.votedFor)
	return err
}

// replaceFile swaps in new contents. A crash leaves the old file or the
// new one, never a mix, because the rename happens all at once.
func replaceFile(path string, data []byte) error {
	tmp := path + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		err = syncDir(filepath.Dir(path))
	}
	return err
}

// link is a connection to one other server, opened when first needed.
type link struct {
	mu     sync.Mutex
	client *rpc.Client
}

// callPeer makes one call to another server and reports whether it worked.
// Never hold kv.mu here: a slow server would freeze this one too.
func (kv *KVServer) callPeer(peer int, method string, args, reply any) bool {
	l := &kv.links[peer]
	l.mu.Lock()
	if kv.isDead() {
		l.mu.Unlock()
		return false
	}
	if l.client == nil {
		conn, err := net.DialTimeout("tcp", kv.peers[peer], peerTimeout)
		if err != nil {
			l.mu.Unlock()
			return false
		}
		l.client = rpc.NewClient(conn)
	}
	client := l.client
	l.mu.Unlock()

	call := client.Go(method, args, reply, nil)
	select {
	case <-call.Done:
		if call.Error == nil {
			return true
		}
	case <-time.After(peerTimeout):
	}
	l.close(client)
	return false
}

// close drops client, unless a newer connection already replaced it.
func (l *link) close(client *rpc.Client) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.client != nil && l.client == client {
		l.client.Close()
		l.client = nil
	}
}

// showEvents is on when running as a real server, so you can watch elections.
var showEvents bool

func (kv *KVServer) announce(event string) {
	if showEvents {
		fmt.Printf("%s server %d, term %d: %s\n", time.Now().Format("15:04:05.000"), kv.me, kv.term, event)
	}
}

/*
The log file is a list of records, one per write:

	4 bytes  length of the data
	4 bytes  checksum of the data
	n bytes  the ClientArgs, encoded with gob
*/
const recordHeader = 8

// encodeRecord turns one write into the bytes we store for it.
func encodeRecord(args ClientArgs) ([]byte, error) {
	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(args); err != nil {
		return nil, err
	}
	record := make([]byte, recordHeader, recordHeader+data.Len())
	binary.LittleEndian.PutUint32(record[0:], uint32(data.Len()))
	binary.LittleEndian.PutUint32(record[4:], crc32.ChecksumIEEE(data.Bytes()))
	return append(record, data.Bytes()...), nil
}

// writeLog returns only once the write is safely on disk.
func (kv *KVServer) writeLog(args ClientArgs) {
	record, err := encodeRecord(args)
	if err == nil {
		_, err = kv.log.Write(record)
	}
	if err == nil {
		err = kv.log.Sync()
	}
	if err != nil {
		// We no longer know what is on disk, so stop instead of
		// confirming a write that might be lost.
		panic(fmt.Sprintf("cannot save to log: %v", err))
	}
}

// openLog opens the log file and replays every write in it.
func (kv *KVServer) openLog() error {
	if err := os.MkdirAll(kv.dataDir, 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(kv.dataDir, "kv.log"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	size, err := kv.replay(file)
	if err == nil {
		// cut off a half-written record, so new ones follow the last good one
		err = file.Truncate(size)
	}
	if err == nil {
		err = file.Sync()
	}
	if err == nil {
		err = syncDir(kv.dataDir)
	}
	if err != nil {
		file.Close()
		return err
	}
	kv.log = file
	return nil
}

// replay applies every complete record and returns where the last one ends.
func (kv *KVServer) replay(file *os.File) (int64, error) {
	all, err := io.ReadAll(file)
	if err != nil {
		return 0, err
	}
	pos := 0
	for len(all)-pos >= recordHeader {
		length := int(binary.LittleEndian.Uint32(all[pos:]))
		checksum := binary.LittleEndian.Uint32(all[pos+4:])
		start := pos + recordHeader
		if length == 0 || length > len(all)-start {
			break // the crash came before this record was fully written
		}
		data := all[start : start+length]
		if crc32.ChecksumIEEE(data) != checksum {
			if start+length == len(all) {
				break // the last record, so also a half-finished write
			}
			// More records follow, so this one was finished and confirmed.
			return 0, fmt.Errorf("log is damaged at byte %d", pos)
		}
		var args ClientArgs
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&args); err != nil {
			return 0, fmt.Errorf("cannot decode the record at byte %d: %w", pos, err)
		}
		kv.apply(args)
		pos = start + length
	}
	return int64(pos), nil
}

// syncDir makes sure a newly created file is still listed after a crash.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

/*
ClientRequest handles Get, Put, and Append. Your implementation
decides when to accept, when to reject with ErrWrongLeader, and how
to produce the reply. At most once semantics keyed on (ClerkId, Seq)
are required: a retried request with the same key returns the same
reply as the first time.
*/
func (kv *KVServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.isDead() {
		reply.Err = ErrShutdown
		return nil
	}
	if kv.role != leader {
		reply.Err = ErrWrongLeader
		if kv.leader != nobody {
			reply.LeaderHint = kv.peers[kv.leader]
		}
		return nil
	}

	// a repeat gets the saved reply and changes nothing
	last, ok := kv.dedup[args.ClerkId]
	if ok && args.Seq <= last.Seq {
		*reply = last.Reply
		return nil
	}

	// save it before doing it; a Get changes nothing, so it is not saved
	if args.Op != OpGet {
		kv.writeLog(args)
	}
	*reply = kv.apply(args)
	return nil
}

// apply does one operation and remembers the reply. Live requests and
// startup replay both use it, so a restart rebuilds exactly the same state.
func (kv *KVServer) apply(args ClientArgs) ClientReply {
	reply := ClientReply{Err: OK}
	switch args.Op {
	case OpGet:
		value, ok := kv.data[args.Key]
		if !ok {
			reply.Err = ErrNoKey
		}
		reply.Value = value
	case OpPut:
		kv.data[args.Key] = args.Value
	case OpAppend:
		old := kv.data[args.Key]
		kv.data[args.Key] = old + args.Value
		reply.Value = old
	}
	kv.dedup[args.ClerkId] = lastRequest{Seq: args.Seq, Reply: reply}
	return reply
}

/*
Kill marks this server dead. Goroutines should notice via
kv.isDead() and exit. RPC handlers should return ErrShutdown after
Kill.
*/
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)

	// the lock lets a request that is still saving finish first
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.log.Close()
	for i := range kv.links {
		l := &kv.links[i]
		l.mu.Lock()
		if l.client != nil {
			l.client.Close()
		}
		l.mu.Unlock()
	}
}

func (kv *KVServer) isDead() bool {
	return atomic.LoadInt32(&kv.dead) != 0
}

/*
Clerk is the client side helper. It hides which server is currently
leader, retries on timeouts, and guarantees at most once via
(ClerkId, Seq).

Given the full server list, a sensible Clerk remembers the last
known leader and tries it first before probing others.
*/
type Clerk struct {
	mu      sync.Mutex
	servers []string
	id      ClerkId
	seq     uint64

	/* Add your state here. */
	current int           // index of the server to try first
	conns   []*rpc.Client // one per server, nil when not connected
}

/*
MakeClerk returns a new Clerk. ClerkId must be unique across all
client processes that will ever share this cluster. A random 64 bit
value from crypto/rand is the usual answer. A per process counter
alone is not enough; see the P2 Piazza thread.
*/
func MakeClerk(servers []string) *Clerk {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return &Clerk{
		servers: servers,
		id:      ClerkId(binary.BigEndian.Uint64(id[:])),
		conns:   make([]*rpc.Client, len(servers)),
	}
}

// send makes one attempt at one server. It returns false if no usable
// reply came back, which does not tell us whether the server did the work.
func (ck *Clerk) send(server int, args ClientArgs) (ClientReply, bool) {
	const timeout = time.Second

	if ck.conns[server] == nil {
		conn, err := net.DialTimeout("tcp", ck.servers[server], timeout)
		if err != nil {
			return ClientReply{}, false
		}
		ck.conns[server] = rpc.NewClient(conn)
	}

	var reply ClientReply
	call := ck.conns[server].Go("KVServer.ClientRequest", args, &reply, nil)
	select {
	case <-call.Done:
		if call.Error == nil && reply.Err != ErrShutdown {
			return reply, true
		}
	case <-time.After(timeout):
	}

	// something went wrong, so connect again next time
	ck.conns[server].Close()
	ck.conns[server] = nil
	return ClientReply{}, false
}

// do sends one operation, trying each server in turn until one answers.
func (ck *Clerk) do(op, key, value string) string {
	// One operation at a time: the server only remembers our newest Seq,
	// so requests must not overtake each other.
	ck.mu.Lock()
	defer ck.mu.Unlock()

	// every retry below reuses this Seq
	args := ClientArgs{Op: op, Key: key, Value: value, ClerkId: ck.id, Seq: ck.nextSeq()}
	for {
		for range ck.servers {
			reply, ok := ck.send(ck.current, args)
			if ok && (reply.Err == OK || reply.Err == ErrNoKey) {
				return reply.Value
			}
			ck.current = (ck.current + 1) % len(ck.servers)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

/*
nextSeq returns a fresh per clerk sequence number. A retry reuses
the Seq of the original.
*/
func (ck *Clerk) nextSeq() Seq {
	return Seq(atomic.AddUint64(&ck.seq, 1))
}

/*
Get returns the current value for key, or "" if missing. Keeps
retrying through timeouts and leader changes. Must be linearizable
with respect to Puts and Appends.
*/
func (ck *Clerk) Get(key string) string {
	return ck.do(OpGet, key, "")
}

/* Put overwrites the value for key. */
func (ck *Clerk) Put(key, value string) {
	ck.do(OpPut, key, value)
}

/*
Append concatenates value to the current value for key and returns
the prior value (the value before this append was applied). A
retried Append must return the same prior value the first attempt
returned.
*/
func (ck *Clerk) Append(key, value string) string {
	return ck.do(OpAppend, key, value)
}

func main() {
	mode := flag.String("mode", "", "kvserver | clerk")
	addr := flag.String("addr", "", "kvserver: this server's RPC address, e.g. localhost:9001")
	me := flag.Int("me", -1, "kvserver: this server's index into -peers")
	peersCSV := flag.String("peers", "", "kvserver / clerk: comma-separated full peer list")
	dataDir := flag.String("data", "", "kvserver: directory for persistent state (created if missing)")
	op := flag.String("op", "", "clerk: get | put | append")
	key := flag.String("key", "", "clerk: key")
	val := flag.String("val", "", "clerk: value for put/append")
	flag.Parse()

	switch *mode {
	case "kvserver":
		if *addr == "" || *me < 0 || *peersCSV == "" || *dataDir == "" {
			die("kvserver mode needs -addr -me -peers -data")
		}
		showEvents = true
		kv := MakeKVServer(splitCSV(*peersCSV), *me, *dataDir)
		rpc.Register(kv)
		serveForever(*addr)
	case "clerk":
		if *peersCSV == "" || *op == "" || *key == "" {
			die("clerk mode needs -peers -op -key")
		}
		ck := MakeClerk(splitCSV(*peersCSV))
		switch *op {
		case "get":
			fmt.Println(ck.Get(*key))
		case "put":
			ck.Put(*key, *val)
		case "append":
			fmt.Println(ck.Append(*key, *val))
		default:
			die("unknown -op: " + *op)
		}
	default:
		die("set -mode to kvserver or clerk")
	}
}

func die(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}

/* net.Listen on tcp addr, loop over rpc.Accept. */
func serveForever(addr string) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		die("cannot listen on " + addr + ": " + err.Error())
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		go rpc.ServeConn(conn)
	}
}

/* Split a comma separated string, trim whitespace. */
func splitCSV(s string) []string {
	var parts []string
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			parts = append(parts, part)
		}
	}
	return parts
}
