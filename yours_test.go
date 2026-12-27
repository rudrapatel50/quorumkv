/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import "testing"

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
