# Redis From Scratch

A Redis-compatible server I am building in Go to learn TCP networking, the RESP protocol, and concurrency.

## Progress

- [ ] Bind to a port
- [ ] Respond to PING
- [ ] Respond to multiple PINGs
- [ ] Handle concurrent clients
- [ ] ECHO
- [ ] SET and GET
- [ ] Key expiry
- [ ] Replication

## Run

```
go run ./app
```

Then connect with `redis-cli` on port 6379.
