// server.go owns the network side: it listens on a TCP port, accepts
// clients, and gives every client its own goroutine.
package main

import (
	"log"
	"net"
)

type Server struct {
	addr string
}

func NewServer(addr string) *Server {
	return &Server{addr: addr}
}

// ListenAndServe opens the port and accepts clients forever.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("listening on %s", s.addr)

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

	buf := make([]byte, 1024)
	// Loop so one client can send many commands over the same connection.
	for {
		if _, err := conn.Read(buf); err != nil {
			return // io.EOF means the client hung up
		}
		// Stage 1: every request gets PONG. The RESP parser comes next.
		conn.Write([]byte("+PONG\r\n"))
	}
}
