# Redis From Scratch

A Redis-compatible server I am building in Go to learn TCP networking, the RESP protocol, and concurrency.

## Progress

- [x] Bind to a port
- [x] Respond to PING
- [x] Respond to multiple PINGs
- [x] Handle concurrent clients
- [x] ECHO
- [x] SET and GET
- [x] Key expiry
- [x] Replication

## Run

```
go run ./cmd/redis-server
```

Then connect with `redis-cli` on port 6379.
