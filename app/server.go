// server.go owns the network side: it listens on a TCP port, accepts
// clients, and gives every client its own goroutine.
package main

import (
	"errors"
	"log"
	"net"
	"time"
)

type Server struct {
	addr  string
	store *Store        // one store shared by every client goroutine
	done  chan struct{} // closed on shutdown to stop background goroutines
}

func NewServer(addr string) *Server {
	return &Server{addr: addr, store: NewStore(), done: make(chan struct{})}
}

// ListenAndServe opens the port and accepts clients forever.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("listening on %s", s.addr)

	// Active expiry: sweep out expired keys 10 times a second.
	s.store.StartSweeper(100*time.Millisecond, s.done)

	for {
		conn, err := ln.Accept() // blocks until a client connects
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		// One goroutine per client. If we called handleConn directly, the
		// loop would be stuck serving client 1 and nobody else could connect.
		// Goroutines start with a ~2 KB stack, so thousands of them are cheap.
		go s.handleConn(conn)
	}
}

// handleConn serves one client until it disconnects.
func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()

	reader := NewRESPReader(conn)
	// Loop so one client can send many commands over the same connection.
	for {
		args, err := reader.ReadCommand()
		if err != nil {
			// Bad RESP: say why, then hang up. Anything else (usually
			// io.EOF, the client hanging up) just ends the loop.
			if perr, ok := errors.AsType[ProtocolError](err); ok {
				conn.Write(errorReply("ERR " + perr.Error()))
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		conn.Write(s.execute(args))
	}
}
