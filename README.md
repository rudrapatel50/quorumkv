# quorumkv

A key-value store that keeps working when servers crash. It runs on three (or five) servers, and they use Raft to agree on every write. I wrote it in Go using only the standard library.

This started as a class project. I came back to it and rebuilt it from the starter code, because I wanted to really understand how Raft works.

## What it does

- `Get`, `Put` and `Append` over RPC
- Picks a new leader when the current one dies
- Only confirms a write once most of the servers have it on disk
- Never applies a write twice, even if the client has to retry
- Takes snapshots so the log stays small
- Lets a server that lost its whole disk rejoin safely

The last one is the trickiest. A server with an empty disk doesn't know what it forgot, so letting it vote right away can lose a confirmed write. It can't vote until it has proof that it caught up.

## Run it

You need Go 1.22 or newer.

```bash
go build -o quorumkv .
```

Start each server in its own terminal:

```bash
./quorumkv -mode kvserver -me 0 -addr localhost:9001 -peers localhost:9001,localhost:9002,localhost:9003 -data data/0
```

```bash
./quorumkv -mode kvserver -me 1 -addr localhost:9002 -peers localhost:9001,localhost:9002,localhost:9003 -data data/1
```

```bash
./quorumkv -mode kvserver -me 2 -addr localhost:9003 -peers localhost:9001,localhost:9002,localhost:9003 -data data/2
```

Then use it from a fourth one:

```bash
./quorumkv -mode clerk -peers localhost:9001,localhost:9002,localhost:9003 -op put -key x -val 7
```

```bash
./quorumkv -mode clerk -peers localhost:9001,localhost:9002,localhost:9003 -op get -key x
```

Now kill the leader with Ctrl+C and run the `get` again. It still works.

## Test it

```bash
go test -race -skip Perf -v .
```

The tests start real servers, kill them, wipe a disk, cut a log record in half, and check that nothing got lost or applied twice.

## Performance

I measured these on my Mac (Apple M2, 8 GB) with all three servers on the same machine.

The class came with a performance test that trains a small model and does one `Get` and one `Put` per step:

```bash
go test -run Perf -v .
```

| Run | Steps per second | Commits per second (all 3 servers added up) |
|---|---|---|
| 1 | 68.8 | 412.8 |
| 2 | 64.0 | 383.8 |
| 3 | 68.1 | 408.3 |

I also ran my own test with more clients:

| Clients | Puts per second | Median time per put |
|---|---|---|
| 1 | 132 | 7.6 ms |
| 10 | 272 | 36 ms |
| 40 | 324 | 119 ms |

Then I killed the leader 15 times with `kill -9`. The next write went through after 450 ms (median), and 933 ms at worst. None of the writes were lost.

It's slow because every write waits for its own disk save, and reads go through the log too. That's safe, but it's the first thing I want to improve.

## Limits

- All servers have to be up the first time you start a new cluster. After that, a majority is enough.
- You can't add or remove servers while it's running.
- I tested crashes by killing the programs, not by cutting the power.

## Files

- `server.go`: the servers and the client
- `sealed.go`: request and reply types from the class
- `server_test.go`: my tests
- `perf_test.go`: the performance test from the class
