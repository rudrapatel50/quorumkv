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
	"slices"
	"strconv"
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
	log   *os.File // the file that entries are saved in

	entries []Entry    // the log after index base; entries[0] only holds the term at base
	base    int        // everything up to here was trimmed and lives in the snapshot
	commit  int        // entries up to here are on a majority and applied to data
	next    []int      // leader only: the next entry to send to each server
	match   []int      // leader only: the last entry each server is known to have
	changed *sync.Cond // wakes everyone who waits for something above to change

	// saved to disk before anyone hears about a change
	term     int // the newest election round we know of
	votedFor int // who got our vote this term, or nobody

	role       role
	leader     int         // who leads this term, or nobody if unknown
	electionAt time.Time   // start an election if nothing is heard by then
	links      []link      // connections to the other servers
	heardFrom  []time.Time // leader only: the last reply from each server

	// Not zero means we started with an empty disk and may not vote yet.
	// It is a random number that names this attempt to join.
	joining uint64
	started time.Time
	joinFor []uint64 // leader only: the join we last added an entry for

	// Part of the replicated state, like data: each server's latest join.
	joined map[string]uint64

	logGrown     int    // bytes added to the log file since it was last trimmed
	snapshotSize int    // bytes the last trim wrote
	incoming     []byte // the pieces of a snapshot the leader is sending us
}

// Entry is one request in the log, and the term of the leader that added it.
type Entry struct {
	Term int
	Args ClientArgs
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
		entries: make([]Entry, 1),
		next:    make([]int, len(peers)),
		match:   make([]int, len(peers)),

		heardFrom: make([]time.Time, len(peers)),
		joinFor:   make([]uint64, len(peers)),
		started:   time.Now(),
		joined:    map[string]uint64{},
	}
	kv.changed = sync.NewCond(&kv.mu)
	if err := kv.checkDisk(); err != nil {
		panic(fmt.Sprintf("cannot use %s: %v", dataDir, err))
	}
	if err := kv.openLog(); err != nil {
		panic(fmt.Sprintf("cannot load data from %s: %v", dataDir, err))
	}
	if err := kv.loadVote(); err != nil {
		panic(fmt.Sprintf("cannot load vote from %s: %v", dataDir, err))
	}
	if _, lastTerm := kv.lastEntry(); lastTerm > kv.term {
		// the term is always saved first, so the vote file has gone missing
		panic(fmt.Sprintf("the log in %s is newer than its vote file", dataDir))
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.resetElectionTimer()
	if len(peers) == 1 {
		kv.startElection() // nobody else to wait for
	}
	go kv.watchLeader()
	if kv.joining != 0 {
		go kv.startNewCluster()
	}
	return kv
}

/*
Joining with an empty disk.

A server whose disk was wiped has forgotten its votes and the entries it
confirmed. If it voted right away, it could help elect a leader that is
missing a committed write. So it copies the log but does not vote, and the
leader does not count its copies, until one of these happens:

 1. The leader adds an entry with this server's join number, and commits it
    with a majority of the OTHER servers. Only an up-to-date leader can do
    that, so when we apply that entry, we have everything we ever confirmed.
 2. Every other server answers and none has any entries. Then nothing was
    ever committed and this is a new cluster. This is why every server must
    be up the first time a cluster starts, but never again after that.
*/
const (
	opJoin = "Join"

	// Long enough for any election that used our forgotten vote to finish.
	joinWait = 2 * peerTimeout
)

var errNotReady = errors.New("server just started with an empty disk")

type StatusArgs struct{}

type StatusReply struct {
	Term  int
	Empty bool // it has no log entries
}

func (kv *KVServer) Status(args StatusArgs, reply *StatusReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return errKilled
	}
	reply.Term = kv.term
	lastIndex, _ := kv.lastEntry()
	reply.Empty = lastIndex == 0
	return nil
}

func (kv *KVServer) joiningPath() string {
	return filepath.Join(kv.dataDir, "joining")
}

// checkDisk decides whether we have to join. The joining file is written
// before anything else, so a crash halfway through cannot skip the rest.
func (kv *KVServer) checkDisk() error {
	hasLog, hasVote := fileExists(kv.logPath()), fileExists(kv.votePath())
	if hasVote && !hasLog {
		return errors.New("the log file is missing; to rejoin from scratch, empty the whole directory")
	}
	if len(kv.peers) == 1 {
		return nil // nobody to join
	}
	if !hasLog && !hasVote {
		if err := os.MkdirAll(kv.dataDir, 0o755); err != nil {
			return err
		}
		if err := replaceFile(kv.joiningPath(), nil); err != nil {
			return err
		}
	}
	if fileExists(kv.joiningPath()) {
		kv.joining = randomID()
	}
	return nil
}

// finishJoin makes us a full member. vote is who we count as having voted
// for this term, since we may have voted before. The caller holds kv.mu.
func (kv *KVServer) finishJoin(vote int) {
	kv.votedFor = vote
	kv.saveVote()
	err := os.Remove(kv.joiningPath())
	if err == nil {
		err = syncDir(kv.dataDir)
	}
	if err != nil {
		panic(fmt.Sprintf("cannot finish joining: %v", err))
	}
	kv.joining = 0
	kv.resetElectionTimer()
	kv.announce("joined the cluster")
}

// startNewCluster is the second way to join: ask everyone whether anything
// was ever written. It gives up once the first way has worked.
func (kv *KVServer) startNewCluster() {
	for {
		newest, allEmpty := 0, true
		for i := range kv.peers {
			if i == kv.me {
				continue
			}
			var reply StatusReply
			if !kv.callPeer(i, "KVServer.Status", StatusArgs{}, &reply) || !reply.Empty {
				allEmpty = false
				break
			}
			newest = max(newest, reply.Term)
		}

		kv.mu.Lock()
		if kv.isDead() || kv.joining == 0 {
			kv.mu.Unlock()
			return
		}
		lastIndex, _ := kv.lastEntry()
		if allEmpty && lastIndex == 0 {
			// We may have voted in the newest term, so only vote after it.
			kv.term = max(kv.term, newest)
			kv.finishJoin(kv.me)
			kv.mu.Unlock()
			return
		}
		kv.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func randomID() uint64 {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return binary.BigEndian.Uint64(id[:]) | 1 // never zero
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
	requestTimeout  = 800 * time.Millisecond // less than the clerk's own timeout
	maxBatch        = 500                    // most entries to send in one call
)

var errKilled = errors.New("server was killed")

type RequestVoteArgs struct {
	Term      int
	Candidate int
	LastIndex int // the candidate's last log entry, so voters can
	LastTerm  int // refuse one that is missing entries they have
}

type RequestVoteReply struct {
	Term    int
	Granted bool
}

// AppendEntries copies log entries to a follower. With no entries it is
// just a heartbeat.
type AppendEntriesArgs struct {
	Term      int
	Leader    int
	PrevIndex int // the entry right before the new ones
	PrevTerm  int
	Entries   []Entry
	Commit    int // how far the leader has committed
}

type AppendEntriesReply struct {
	Term      int
	Success   bool
	RetryFrom int    // when Success is false: resend starting here
	Joining   uint64 // not zero: this copy does not count, see KVServer.joining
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
// If we are the leader, it checks that we can still reach a majority.
func (kv *KVServer) watchLeader() {
	for {
		time.Sleep(10 * time.Millisecond)
		kv.mu.Lock()
		if kv.isDead() {
			kv.mu.Unlock()
			return
		}
		if kv.role == leader && !kv.reachesMajority() {
			// We cannot commit anything, so let clerks look elsewhere.
			kv.announce("lost touch with the majority")
			kv.role = follower
			kv.leader = nobody
			kv.resetElectionTimer()
		}
		if kv.role != leader && kv.joining == 0 && time.Now().After(kv.electionAt) {
			kv.startElection()
		}
		kv.changed.Broadcast() // so that waiters notice when time runs out
		kv.mu.Unlock()
	}
}

// reachesMajority reports whether enough servers answered recently. The
// caller holds kv.mu.
func (kv *KVServer) reachesMajority() bool {
	n := 1 // ourselves
	for i := range kv.peers {
		if i != kv.me && time.Since(kv.heardFrom[i]) < 2*electionTimeout {
			n++
		}
	}
	return n >= majority(len(kv.peers))
}

// startElection votes for itself and asks everyone else. The caller holds kv.mu.
func (kv *KVServer) startElection() {
	kv.term++
	kv.role = candidate
	kv.leader = nobody
	kv.votedFor = kv.me
	kv.saveVote()
	kv.resetElectionTimer()

	lastIndex, lastTerm := kv.lastEntry()
	args := RequestVoteArgs{Term: kv.term, Candidate: kv.me, LastIndex: lastIndex, LastTerm: lastTerm}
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
				kv.stepDown(reply.Term, nobody)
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
	lastIndex, _ := kv.lastEntry()

	for i := range kv.peers {
		kv.next[i] = lastIndex + 1 // a guess; followers correct it
		kv.match[i] = 0
		kv.heardFrom[i] = time.Now()
		kv.joinFor[i] = 0
		if i != kv.me {
			go kv.replicate(i, kv.term)
		}
	}
	// Entries from older terms only commit once one of ours follows them.
	// Add an empty one now, so they do not wait for the next request.
	kv.addEntry(ClientArgs{})
}

// addEntry puts a new entry in our own log. The caller holds kv.mu and is
// the leader.
func (kv *KVServer) addEntry(args ClientArgs) {
	lastIndex, _ := kv.lastEntry()
	kv.saveEntries(lastIndex+1, []Entry{{Term: kv.term, Args: args}})
	kv.match[kv.me] = lastIndex + 1
	kv.advanceCommit() // enough on its own in a cluster of one
	kv.changed.Broadcast()
}

// stepDown joins a newer term as a follower, and records our vote in it (or
// nobody). The caller holds kv.mu.
func (kv *KVServer) stepDown(term, vote int) {
	if kv.role == leader {
		kv.announce("no longer the leader")
	}
	kv.term = term
	kv.votedFor = vote
	kv.role = follower
	kv.leader = nobody
	kv.saveVote()
}

// lastEntry returns the index and term of the newest entry. The caller holds kv.mu.
func (kv *KVServer) lastEntry() (index, term int) {
	index = kv.base + len(kv.entries) - 1
	return index, kv.termAt(index)
}

// termAt returns the term of the entry at index, which must be from base to
// the end of the log. The caller holds kv.mu.
func (kv *KVServer) termAt(index int) int {
	return kv.entries[index-kv.base].Term
}

// entriesFrom returns the entries at index from and later. The caller holds kv.mu.
func (kv *KVServer) entriesFrom(from int) []Entry {
	return kv.entries[from-kv.base:]
}

// leads reports whether we still lead this term. The caller holds kv.mu.
func (kv *KVServer) leads(term int) bool {
	return !kv.isDead() && kv.role == leader && kv.term == term
}

// replicate keeps one follower up to date for as long as we lead this term.
// It sends new entries right away, and a heartbeat when there are none.
func (kv *KVServer) replicate(peer, term int) {
	var lastSent time.Time
	failed := false

	kv.mu.Lock()
	defer kv.mu.Unlock()
	upToDate := func() bool {
		lastIndex, _ := kv.lastEntry()
		return kv.next[peer] > lastIndex
	}
	for {
		for kv.leads(term) && time.Since(lastSent) < heartbeatEvery && (failed || upToDate()) {
			kv.changed.Wait()
		}
		if !kv.leads(term) {
			return
		}
		lastSent = time.Now()

		from := kv.next[peer]
		if from <= kv.base {
			// it needs entries we no longer have
			failed = !kv.sendSnapshot(peer, term)
			continue
		}
		entries := kv.entriesFrom(from)
		entries = slices.Clone(entries[:min(len(entries), maxBatch)])
		args := AppendEntriesArgs{
			Term:      term,
			Leader:    kv.me,
			PrevIndex: from - 1,
			PrevTerm:  kv.termAt(from - 1),
			Entries:   entries,
			Commit:    kv.commit,
		}

		kv.mu.Unlock() // never hold the lock during a network call
		var reply AppendEntriesReply
		failed = !kv.callPeer(peer, "KVServer.AppendEntries", args, &reply)
		kv.mu.Lock()

		if failed || !kv.heardBack(peer, term, reply.Term, reply.Joining) {
			continue
		}
		if reply.Success {
			kv.nowHas(peer, from+len(entries)-1, reply.Joining)
		} else {
			// its log differs from ours, so go back and try from earlier
			kv.next[peer] = max(1, min(reply.RetryFrom, from-1))
		}
	}
}

// heardBack handles what every reply from a follower has in common. It
// reports whether we still lead. The caller holds kv.mu.
func (kv *KVServer) heardBack(peer, term, replyTerm int, joining uint64) bool {
	if !kv.leads(term) {
		return false
	}
	if replyTerm > term {
		kv.stepDown(replyTerm, nobody)
		return false
	}
	kv.heardFrom[peer] = time.Now()
	if joining != 0 {
		kv.match[peer] = 0 // it may have lost what it confirmed before
		if kv.joinFor[peer] != joining {
			kv.joinFor[peer] = joining
			kv.addEntry(ClientArgs{Op: opJoin, Key: strconv.Itoa(peer), ClerkId: ClerkId(joining)})
		}
	}
	return true
}

// nowHas records that a follower matches our log up to index. The caller holds kv.mu.
func (kv *KVServer) nowHas(peer, index int, joining uint64) {
	kv.next[peer] = index + 1
	if joining == 0 {
		kv.match[peer] = index
		kv.advanceCommit()
	}
}

// advanceCommit commits what a majority now has. The caller holds kv.mu.
func (kv *KVServer) advanceCommit() {
	// sorted, everything from this position up is a majority of servers
	match := slices.Clone(kv.match)
	slices.Sort(match)
	n := match[len(match)-majority(len(match))]

	// An older term's entry can be on a majority and still be replaced, so
	// it only counts once an entry from our own term follows it.
	if n > kv.commit && kv.termAt(n) == kv.term {
		kv.commitTo(n)
	}
}

// commitTo applies entries in order, up to and including n. The caller holds kv.mu.
func (kv *KVServer) commitTo(n int) {
	for kv.commit < n {
		kv.commit++
		kv.apply(kv.entriesFrom(kv.commit)[0].Args)
	}
	kv.trimLog()
	kv.changed.Broadcast()
}

// CommitCount is used by the performance test.
func (kv *KVServer) CommitCount() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.commit
}

// RequestVote is called by a candidate that wants our vote.
func (kv *KVServer) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return errKilled
	}
	if kv.joining != 0 {
		reply.Term = kv.term // we may have voted before and forgotten it
		return nil
	}
	if args.Term < kv.term {
		reply.Term = kv.term // an old election
		return nil
	}

	newTerm := args.Term > kv.term
	free := newTerm || kv.votedFor == nobody || kv.votedFor == args.Candidate
	// If its log is behind ours, it may be missing a committed entry.
	lastIndex, lastTerm := kv.lastEntry()
	complete := args.LastTerm > lastTerm || (args.LastTerm == lastTerm && args.LastIndex >= lastIndex)

	vote := kv.votedFor
	if newTerm {
		vote = nobody
	}
	if free && complete {
		vote = args.Candidate
		reply.Granted = true
		kv.resetElectionTimer()
	}
	if newTerm {
		kv.stepDown(args.Term, vote)
	} else if vote != kv.votedFor {
		kv.votedFor = vote
		kv.saveVote()
	}
	reply.Term = kv.term
	return nil
}

// AppendEntries is called by the leader to add entries and show it is alive.
func (kv *KVServer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if err := kv.canFollow(); err != nil {
		return err
	}
	current := kv.follow(args.Term, args.Leader)
	reply.Term, reply.Joining = kv.term, kv.joining
	if !current {
		return nil
	}

	// Entries we trimmed are committed, so they match. Skip past them.
	if skip := kv.base - args.PrevIndex; skip > 0 {
		args.PrevIndex, args.PrevTerm = kv.base, kv.termAt(kv.base)
		args.Entries = args.Entries[min(skip, len(args.Entries)):]
	}

	// The new entries only fit if our logs match just before them.
	lastIndex, _ := kv.lastEntry()
	if args.PrevIndex > lastIndex {
		reply.RetryFrom = lastIndex + 1 // we are missing some
		return nil
	}
	if bad := kv.termAt(args.PrevIndex); bad != args.PrevTerm {
		// skip back over the whole term that does not match
		i := args.PrevIndex
		for i > kv.base+1 && kv.termAt(i-1) == bad {
			i--
		}
		reply.RetryFrom = i
		return nil
	}

	// Skip what we already have. The message may be an old copy, so only
	// drop our entries when one of them really disagrees.
	for i, e := range args.Entries {
		index := args.PrevIndex + 1 + i
		if index > lastIndex || kv.termAt(index) != e.Term {
			kv.saveEntries(index, args.Entries[i:])
			break
		}
	}
	reply.Success = true

	// this message only proves that we match the leader up to its last entry
	kv.commitTo(min(args.Commit, args.PrevIndex+len(args.Entries)))
	reply.Joining = kv.joining // that may have completed our join
	return nil
}

// canFollow reports why we cannot take messages from a leader, if so. The
// caller holds kv.mu.
func (kv *KVServer) canFollow() error {
	if kv.isDead() {
		return errKilled
	}
	if kv.joining != 0 && time.Since(kv.started) < joinWait {
		return errNotReady
	}
	return nil
}

// follow accepts a message from the leader of a term. It returns false if
// that leader is an old one; our term in the reply then makes it step down.
// The caller holds kv.mu.
func (kv *KVServer) follow(term, from int) bool {
	if term < kv.term {
		return false
	}
	if term > kv.term {
		kv.stepDown(term, nobody)
	}
	kv.role = follower // a candidate that lost gives up here
	kv.leader = from
	kv.resetElectionTimer()
	return true
}

/*
Snapshots.

The log would grow forever, so once in a while a server saves everything the
log has produced so far, and trims the log. A follower that needs entries we
already trimmed gets the snapshot instead.
*/

// Snapshot is the result of applying every entry up to and including Index.
type Snapshot struct {
	Index  int
	Term   int
	Data   map[string]string
	Dedup  map[ClerkId]lastRequest // without it, a retry could be applied twice
	Joined map[string]uint64
}

// These only change in tests.
var (
	// Trim once the log has grown by this many bytes, or by the size of the
	// snapshot if that is more, so big snapshots are written less often.
	trimAfter = 256 << 10
	// Keep this many entries, so a follower that is only a little behind
	// does not need the whole snapshot.
	keepEntries = 100
)

const snapshotPiece = 256 << 10 // bytes to send at a time

// takeSnapshot describes our state right now. It shares our maps, so use it
// before letting go of the lock. The caller holds kv.mu.
func (kv *KVServer) takeSnapshot() *Snapshot {
	return &Snapshot{Index: kv.commit, Term: kv.termAt(kv.commit), Data: kv.data, Dedup: kv.dedup, Joined: kv.joined}
}

// useSnapshot replaces our state. The caller holds kv.mu.
func (kv *KVServer) useSnapshot(snap *Snapshot) {
	kv.commit = snap.Index
	kv.data, kv.dedup, kv.joined = snap.Data, snap.Dedup, snap.Joined
	// gob does not send empty maps
	if kv.data == nil {
		kv.data = map[string]string{}
	}
	if kv.dedup == nil {
		kv.dedup = map[ClerkId]lastRequest{}
	}
	if kv.joined == nil {
		kv.joined = map[string]uint64{}
	}
}

// trimLog drops old entries if the log has grown enough. The caller holds kv.mu.
func (kv *KVServer) trimLog() {
	if kv.logGrown < max(trimAfter, kv.snapshotSize) {
		return
	}
	base := max(kv.base, kv.commit-keepEntries)
	kv.rewriteLog(base, kv.termAt(base), kv.entriesFrom(base)[1:])
}

// rewriteLog replaces the log file with a snapshot of our state and the
// entries after base. It happens all at once, so a crash leaves either the
// old file or the new one, and both are complete. The caller holds kv.mu.
func (kv *KVServer) rewriteLog(base, baseTerm int, entries []Entry) {
	record, err := encodeRecord(logRecord{Snapshot: kv.takeSnapshot(), PrevTerm: baseTerm, First: base + 1, Entries: entries})
	if err == nil {
		err = replaceFile(kv.logPath(), record)
	}
	var file *os.File
	if err == nil {
		file, err = os.OpenFile(kv.logPath(), os.O_RDWR|os.O_APPEND, 0o644)
	}
	if err != nil {
		panic(fmt.Sprintf("cannot trim log: %v", err))
	}
	kv.log.Close()
	kv.log = file
	kv.logGrown, kv.snapshotSize = 0, len(record)

	// a new slice, so the memory of the old entries is freed
	kv.entries = append([]Entry{{Term: baseTerm}}, entries...)
	kv.base = base
}

type InstallSnapshotArgs struct {
	Term   int
	Leader int
	Index  int    // the last entry the snapshot includes
	Offset int    // where this piece goes
	Piece  []byte // part of an encoded logRecord
	Last   bool
}

type InstallSnapshotReply struct {
	Term      int
	Installed bool // the follower has everything up to Index
	Restart   bool // the pieces do not fit together, so start over
	Joining   uint64
}

// sendSnapshot brings a follower up to our commit index. It goes in pieces,
// because each one also counts as a heartbeat: one long message would make
// the follower think we died. The caller holds kv.mu.
func (kv *KVServer) sendSnapshot(peer, term int) bool {
	index := kv.commit
	record, err := encodeRecord(logRecord{Snapshot: kv.takeSnapshot()})
	if err != nil {
		panic(fmt.Sprintf("cannot encode snapshot: %v", err))
	}
	for offset := 0; offset < len(record); offset += snapshotPiece {
		end := min(offset+snapshotPiece, len(record))
		args := InstallSnapshotArgs{
			Term:   term,
			Leader: kv.me,
			Index:  index,
			Offset: offset,
			Piece:  record[offset:end],
			Last:   end == len(record),
		}
		kv.mu.Unlock()
		var reply InstallSnapshotReply
		ok := kv.callPeer(peer, "KVServer.InstallSnapshot", args, &reply)
		kv.mu.Lock()
		if !ok || !kv.heardBack(peer, term, reply.Term, reply.Joining) || reply.Restart {
			return false
		}
		if reply.Installed {
			kv.nowHas(peer, index, reply.Joining)
			return true
		}
	}
	return false
}

// InstallSnapshot is called by the leader when we are too far behind.
func (kv *KVServer) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if err := kv.canFollow(); err != nil {
		return err
	}
	current := kv.follow(args.Term, args.Leader)
	reply.Term, reply.Joining = kv.term, kv.joining
	if !current {
		return nil
	}
	if args.Index <= kv.commit {
		reply.Installed = true // never go back to an older state
		return nil
	}

	if args.Offset == 0 {
		kv.incoming = nil
	}
	if args.Offset != len(kv.incoming) {
		reply.Restart = true
		return nil
	}
	kv.incoming = append(kv.incoming, args.Piece...)
	if !args.Last {
		return nil
	}
	record, size, err := decodeRecord(kv.incoming)
	complete := err == nil && size == len(kv.incoming) && record.Snapshot != nil
	kv.incoming = nil
	if !complete {
		reply.Restart = true // pieces of two different snapshots
		return nil
	}

	// Keep our entries after the snapshot only if our log agrees with it.
	snap := record.Snapshot
	var after []Entry
	if lastIndex, _ := kv.lastEntry(); snap.Index <= lastIndex && kv.termAt(snap.Index) == snap.Term {
		after = kv.entriesFrom(snap.Index + 1)
	}
	kv.useSnapshot(snap)
	kv.entries = append([]Entry{{Term: snap.Term}}, after...)
	kv.base = snap.Index
	kv.rewriteLog(kv.base, snap.Term, kv.entries[1:])

	// The entry that completes our join may be inside the snapshot.
	if kv.joining != 0 && kv.joined[strconv.Itoa(kv.me)] == kv.joining {
		kv.finishJoin(kv.leader)
	}
	kv.resetElectionTimer() // saving may have taken a while
	kv.changed.Broadcast()
	reply.Installed, reply.Joining = true, kv.joining
	return nil
}

func (kv *KVServer) logPath() string {
	return filepath.Join(kv.dataDir, "kv.log")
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
The log file is a list of records. Each one is saved with a single sync:

	4 bytes  length of the data
	4 bytes  checksum of the data
	n bytes  a logRecord, encoded with gob

Records are only ever added at the end. To replace entries, we add a record
whose First is an index we already have. Trimming the log writes a new file
that starts with a snapshot.
*/
type logRecord struct {
	First   int // the index of the first entry here
	Entries []Entry

	Snapshot *Snapshot // only in the first record, if the log was trimmed
	PrevTerm int       // with a snapshot: the term of the entry before First
}

const recordHeader = 8

// encodeRecord turns a record into the bytes we store for it.
func encodeRecord(r logRecord) ([]byte, error) {
	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(r); err != nil {
		return nil, err
	}
	record := make([]byte, recordHeader, recordHeader+data.Len())
	binary.LittleEndian.PutUint32(record[0:], uint32(data.Len()))
	binary.LittleEndian.PutUint32(record[4:], crc32.ChecksumIEEE(data.Bytes()))
	return append(record, data.Bytes()...), nil
}

// saveEntries puts entries in the log starting at index first, replacing
// anything already there. It returns once they are safely on disk. The
// caller holds kv.mu.
func (kv *KVServer) saveEntries(first int, entries []Entry) {
	if first <= kv.commit {
		panic(fmt.Sprintf("bug: entry %d is committed and must never change", first))
	}
	record, err := encodeRecord(logRecord{First: first, Entries: entries})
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
	kv.entries = append(kv.entries[:first-kv.base], entries...)
	kv.logGrown += len(record)
}

var (
	errUnfinished = errors.New("record is not complete")
	errDamaged    = errors.New("record is damaged")
)

// decodeRecord reads the record at the start of b, and returns its size.
func decodeRecord(b []byte) (r logRecord, size int, err error) {
	if len(b) < recordHeader {
		return r, 0, errUnfinished
	}
	length := int(binary.LittleEndian.Uint32(b))
	if length == 0 || length > len(b)-recordHeader {
		return r, 0, errUnfinished
	}
	size = recordHeader + length
	data := b[recordHeader:size]
	if crc32.ChecksumIEEE(data) != binary.LittleEndian.Uint32(b[4:]) {
		return r, size, errDamaged
	}
	err = gob.NewDecoder(bytes.NewReader(data)).Decode(&r)
	return r, size, err
}

// openLog opens the log file and loads every entry in it.
func (kv *KVServer) openLog() error {
	if err := os.MkdirAll(kv.dataDir, 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(kv.logPath(), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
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

// replay loads every complete record and returns where the last one ends.
// Entries after the snapshot are not applied yet: only a leader can tell
// which ones are committed.
func (kv *KVServer) replay(file *os.File) (int64, error) {
	all, err := io.ReadAll(file)
	if err != nil {
		return 0, err
	}
	pos := 0
	for pos < len(all) {
		r, size, err := decodeRecord(all[pos:])
		if err == errUnfinished || (err == errDamaged && pos+size == len(all)) {
			break // the crash came before this last record was fully written
		}
		if err != nil {
			// More records follow, so this one was finished and confirmed.
			return 0, fmt.Errorf("log at byte %d: %w", pos, err)
		}
		if r.Snapshot != nil {
			if pos != 0 || r.First-1 > r.Snapshot.Index {
				return 0, fmt.Errorf("unexpected snapshot at byte %d", pos)
			}
			kv.useSnapshot(r.Snapshot)
			kv.base = r.First - 1
			kv.entries = []Entry{{Term: r.PrevTerm}}
			kv.snapshotSize = size
		} else {
			if lastIndex, _ := kv.lastEntry(); r.First <= kv.commit || r.First > lastIndex+1 {
				return 0, fmt.Errorf("the record at byte %d does not follow the ones before it", pos)
			}
			kv.logGrown += size
		}
		kv.entries = append(kv.entries[:r.First-kv.base], r.Entries...)
		pos += size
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

	term := kv.term
	deadline := time.Now().Add(requestTimeout)
	saved := false
	for {
		if kv.isDead() {
			reply.Err = ErrShutdown
			return nil
		}
		// Done, either just now or by an earlier try of the same request.
		last, ok := kv.dedup[args.ClerkId]
		if ok && args.Seq <= last.Seq {
			*reply = last.Reply
			return nil
		}
		if !kv.leads(term) {
			reply.Err = ErrWrongLeader
			if kv.leader != nobody {
				reply.LeaderHint = kv.peers[kv.leader]
			}
			return nil
		}
		if time.Now().After(deadline) {
			reply.Err = ErrTimeout // no majority; the clerk will try elsewhere
			return nil
		}
		if saved {
			kv.changed.Wait()
			continue
		}

		// Add it to our log, then wait for a majority. Gets go through the
		// log too: a leader that was replaced without knowing it can never
		// commit, so it can never answer with old data.
		saved = true
		kv.addEntry(args)
	}
}

// apply does one committed operation and remembers the reply. Every server
// applies the same entries in the same order, so they all end up the same.
func (kv *KVServer) apply(args ClientArgs) {
	if args.Op == "" {
		return // a new leader's empty entry
	}
	if args.Op == opJoin {
		kv.joined[args.Key] = uint64(args.ClerkId)
		if kv.joining != 0 && kv.joining == uint64(args.ClerkId) {
			kv.finishJoin(kv.leader)
		}
		return
	}
	// a retry can put the same request in the log twice
	if last, ok := kv.dedup[args.ClerkId]; ok && args.Seq <= last.Seq {
		return
	}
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
	kv.changed.Broadcast()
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
	return &Clerk{
		servers: servers,
		id:      ClerkId(randomID()),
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
