// Package server ties the protocol and the store to the network.
//
// server.go owns the network side: it listens on a TCP port, accepts
// clients, and gives every client its own goroutine.
package server

import (
	"errors"
	"log"
	"net"
	"strings"
	"time"

	"github.com/poudelrohan/redis-from-scratch/internal/resp"
	"github.com/poudelrohan/redis-from-scratch/internal/store"
)

// Config is everything you can set from the command line.
type Config struct {
	Addr      string // where to listen, e.g. ":6379"
	ReplicaOf string // "host port" of a master to copy; empty means "be a master"
}

type Server struct {
	addr  string
	store *store.Store  // one store shared by every client goroutine
	done  chan struct{} // closed on shutdown to stop background goroutines
	repl  *replication  // replication state; see replication.go
}

func New(cfg Config) (*Server, error) {
	repl, err := newReplication(cfg.ReplicaOf)
	if err != nil {
		return nil, err
	}
	return &Server{
		addr:  cfg.Addr,
		store: store.New(),
		done:  make(chan struct{}),
		repl:  repl,
	}, nil
}

// ListenAndServe opens the port and accepts clients until the listener closes.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("listening on %s", ln.Addr())
	return s.Serve(ln)
}

// Serve accepts clients on an already-open listener. It's split out from
// ListenAndServe so tests can listen on a random free port (":0").
func (s *Server) Serve(ln net.Listener) error {
	// Active expiry: sweep out expired keys 10 times a second.
	s.store.StartSweeper(100*time.Millisecond, s.done)

	// A replica connects out to its master in the background while it
	// serves its own clients (reads only) here.
	if s.repl.isReplica() {
		go s.followMaster(ln.Addr().(*net.TCPAddr).Port)
	}

	for {
		conn, err := ln.Accept() // blocks until a client connects
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // listener was closed: normal shutdown
			}
			log.Printf("accept: %v", err)
			continue
		}
		// One goroutine per client. If we called handleConn directly, the
		// loop would be stuck serving client 1 and nobody else could connect.
		// Goroutines start with a ~2 KB stack, so thousands of them are cheap.
		go s.handleConn(conn)
	}
}

// Close stops the server's background goroutines. The caller closes the
// listener, which makes Serve return.
func (s *Server) Close() {
	close(s.done)
	s.repl.closeMasterLink()
}

// handleConn serves one client until it disconnects.
func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()

	reader := resp.NewReader(conn)
	// Loop so one client can send many commands over the same connection.
	for {
		args, err := reader.ReadCommand()
		if err != nil {
			// Bad RESP: say why, then hang up. Anything else (usually
			// io.EOF, the client hanging up) just ends the loop.
			if perr, ok := errors.AsType[resp.ProtocolError](err); ok {
				conn.Write(resp.Error("ERR " + perr.Error()))
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		// PSYNC means "this client is a replica". The connection stops being
		// request/reply and becomes a one-way stream of writes to it.
		if strings.EqualFold(args[0], "PSYNC") {
			s.serveReplica(conn, reader)
			return
		}
		conn.Write(s.execute(args))
	}
}
