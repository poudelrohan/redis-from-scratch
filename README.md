# Redis From Scratch

A Redis-compatible server in Go, built with only the standard library. The real `redis-cli` connects to it unmodified, and it does master-replica replication that works with real Redis too: a real `redis-server` can replicate from it, and it can replicate from one.

I built it to learn how a networked database works underneath: TCP, a wire protocol, concurrency, and keeping copies of data in sync.

## What it does

- **Speaks RESP**, Redis's wire protocol, over raw TCP. Handles partial reads, pipelined commands, and bad input.
- **One goroutine per client**, so a slow or stalled client never blocks anyone else.
- **Commands:** `PING`, `ECHO`, `SET` (with `EX`, `PX`, `NX`), `GET`, `DEL`, `EXISTS`, `TTL`, `PTTL`, `INFO replication`
- **Key expiry** to the millisecond. Expired keys are removed when read, and by a background sweep 10 times a second.
- **Thread-safe store** behind a read-write mutex.
- **Replication:** `--replicaof "host port"` starts a read-only replica. It handshakes with the master, receives a full copy of the data, then gets every write as it happens. If the master restarts, the replica reconnects and resyncs.

## Run it

```bash
brew install redis            # only for redis-cli
go run ./cmd/redis-server     # master on :6379
redis-cli set greeting hello px 5000
redis-cli get greeting
```

Start a replica in a second terminal:

```bash
go run ./cmd/redis-server --port 6380 --replicaof "localhost 6379"
redis-cli -p 6380 get greeting
```

Or see everything at once with `./scripts/demo.sh` (add `--pause` to step through it).

## How it works

```
 redis-cli ──TCP──▶ accept loop ──▶ goroutine per client
                                     │
                                     │ read bytes ─▶ resp.Reader ─▶ ["SET","k","v"]
                                     │                                  │
                                     │                           command table
                                     │                                  │
                                     │                    store (map + RWMutex)
                                     │                                  │
                                     ◀──────────── "+OK\r\n" ◀──────────┘
                                                                        │
                                              (master only) forward the same
                                              command to each replica's queue
```

**One request, start to finish.** `redis-cli set foo bar` sends `*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n`: an array of three bulk strings, each with its length up front. The client's goroutine parses that into `["SET", "foo", "bar"]`, looks up `SET` in the command table, takes the store's write lock, updates the map, and replies `+OK\r\n`. On a master, the same command is then queued for every replica.

**Replication.** A replica connects to the master like a normal client and sends `PING`, two `REPLCONF`s, and `PSYNC ? -1` ("I have nothing, send everything"). The master answers `+FULLRESYNC <id> <offset>`, sends an RDB file, and then sends its current keys as `SET` commands. After that the connection is one-way: every write on the master is forwarded, and the replica applies it without replying. Both sides count the bytes of that stream (the offset), so equal offsets mean the replica is caught up.

## Design decisions

| Decision | Why | Tradeoff |
|---|---|---|
| Goroutine per client | Simple blocking code; Go's scheduler makes goroutines cheap (~2 KB each) | Real Redis runs commands on a single thread with an event loop, so its data needs no locks |
| `sync.RWMutex` on the store | Many reads can run in parallel; writes get exclusive access | One lock for the whole map; a sharded map would scale further |
| Expiry stored as a deadline, checked lazily plus a sweep | Nothing has to count down, and keys nobody reads still get freed | The sweep scans the whole map; Redis samples 20 keys at a time instead |
| Apply and forward a write under one lock | Replicas receive writes in exactly the order the master applied them, and a joining replica can't miss a write between snapshot and stream | All writes on a master run one at a time (they already did, because of the store lock) |
| Per-replica queue with its own goroutine | A slow replica can't stall the master or other replicas; if its queue fills it is dropped and resyncs | A replica that falls too far behind is disconnected and must resync from scratch |
| Snapshot sent as `SET` commands after an empty RDB file | Much simpler than writing a binary RDB encoder, and real Redis replicas still accept it | Against a real Redis *master*, this replica ignores the RDB contents, so it only gets writes made after it connects |

Replication is asynchronous, like Redis's default: the master replies to the client before replicas have the write. If the master crashes at that moment, the write can be lost.

## Tests

```bash
go test -race ./...
```

- **Protocol:** every input is also fed one byte at a time, to prove nothing assumes a command arrives in one TCP read.
- **Store:** an injected clock makes expiry tests instant and deterministic; 100 goroutines hammer the store under the race detector; 100 goroutines race for `SET NX` and exactly one must win.
- **Server:** 50 concurrent clients; a client that stalls halfway through a command while another is served normally.
- **Replication:** snapshot plus stream to two replicas, matching offsets, read-only replicas, 1,000 concurrent writes ending in the same value on both sides, and no write lost while a replica joins mid-traffic.

## Layout

```
cmd/redis-server/   main: flags, start the server
internal/resp/      RESP parsing and encoding (knows nothing about data)
internal/store/     the key-value map, locking, expiry (knows nothing about networking)
internal/server/    TCP, the command table, replication
scripts/demo.sh     a scripted tour
```

## Not implemented

Persistence to disk (RDB/AOF), data types other than strings, partial resync after a short disconnect (replicas always do a full resync), `WAIT`, transactions, and pub/sub.
