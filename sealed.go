/*
sealed.go

The requests and replies that clerks and servers send each other. The
messages between servers are in server.go.
*/

package main

type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrNetwork     Err = "ErrNetwork"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrShutdown    Err = "ErrShutdown"
)

const (
	OpGet    = "Get"
	OpPut    = "Put"
	OpAppend = "Append"
)

/*
ClerkId identifies one client. It is picked at random when the client
starts and sent with every request.
*/
type ClerkId uint64

/*
Seq numbers the requests of one Clerk, going up by one each time. A
retry has the same (ClerkId, Seq) as the original, which is how servers
recognize it.
*/
type Seq uint64

type ClientArgs struct {
	Op      string
	Key     string
	Value   string
	ClerkId ClerkId
	Seq     Seq
}

type ClientReply struct {
	Err        Err
	Value      string
	LeaderHint string
}
