// replication.go: master-replica replication.
//
// A server is a master unless it was started with --replicaof "host port",
// in which case it is a read-only replica that copies that master.
//
// How a replica joins:
//
//  1. Handshake. The replica connects to the master like any client and sends:
//     PING                          -> +PONG   are you there?
//     REPLCONF listening-port 6380  -> +OK     the port I serve clients on
//     REPLCONF capa psync2          -> +OK     the protocol version I speak
//     PSYNC ? -1                    -> +FULLRESYNC <replid> <offset>
//     "? -1" means "I have nothing, send me everything".
//
//  2. Full resync. The master sends a snapshot of its data. Real Redis sends
//     a binary RDB file. We send an empty RDB file (so a real Redis replica
//     still accepts us) followed by every existing key as a SET command.
//
//  3. Streaming. From then on the connection is one-way: every write a client
//     makes on the master (SET, DEL) is forwarded to every replica, in the
//     same RESP form the client sent. The replica applies it and sends no reply.
//
// This is ASYNCHRONOUS replication: the master answers the client right away
// and does not wait for replicas. That keeps writes fast, but if the master
// crashes just after a write, the replicas may never see it. Replicas
// are "eventually consistent".
package server

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/poudelrohan/redis-from-scratch/internal/resp"
)

// An RDB file with no keys in it, as written by Redis 7.2.
var emptyRDB, _ = hex.DecodeString("524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2")

// How many forwarded writes may queue up for one replica before we decide it
// is too slow and disconnect it (it will reconnect and full-resync).
const replicaQueueSize = 10_000

type replication struct {
	// replID names this master's dataset: 40 random hex characters, made
	// fresh at every start. A replica learns it during the handshake.
	replID string

	// masterAddr is the master we copy, as "host:port". Empty on a master.
	masterAddr string

	// mu guards everything below. On a master it is also held while a write
	// command runs AND is forwarded, which makes those one atomic step
	// (see executeWrite for why that matters).
	mu sync.Mutex

	// offset counts the bytes of write commands in the replication stream:
	// bytes sent to replicas on a master, bytes applied on a replica.
	offset int64

	replicas map[net.Conn]*replica // master: connected replicas

	masterConn net.Conn // replica: the live link to the master
	linkUp     bool     // replica: handshake done and streaming
}

// replica is the master's view of one connected replica.
type replica struct {
	conn net.Conn
	out  chan []byte // writes waiting to be sent, in order
}

// newReplication parses --replicaof ("host port", the same format Redis uses).
func newReplication(replicaOf string) (*replication, error) {
	r := &replication{replID: randomID(), replicas: make(map[net.Conn]*replica)}
	if replicaOf != "" {
		f := strings.Fields(replicaOf)
		if len(f) != 2 {
			return nil, fmt.Errorf(`--replicaof wants "host port", got %q`, replicaOf)
		}
		r.masterAddr = net.JoinHostPort(f[0], f[1])
	}
	return r, nil
}

func (r *replication) isReplica() bool { return r.masterAddr != "" }

// ---------------------------------------------------------------------------
// Master side
// ---------------------------------------------------------------------------

// executeWrite runs a write command (SET, DEL) from a client.
func (s *Server) executeWrite(cmd command, args []string) []byte {
	rp := s.repl
	if rp.isReplica() {
		// A write accepted here would never reach the master or the other
		// replicas, so the copies would silently drift apart. Redis refuses
		// with this exact error.
		return resp.Error("READONLY You can't write against a read only replica.")
	}

	// Holding rp.mu makes "apply the write, then forward it" one atomic step.
	// Without it, two clients could write the same key at the same time:
	// A applies, B applies, B forwards, A forwards. The master ends up with
	// B's value, but replicas apply them in the other order and end up with
	// A's. With the lock, the forwarding order always matches the apply order.
	// It also lets a new replica take a snapshot with nothing slipping between
	// the snapshot and the stream (see startFullResync).
	rp.mu.Lock()
	defer rp.mu.Unlock()

	reply := cmd.run(s, args[1:])
	if len(reply) > 0 && reply[0] != '-' { // errors changed nothing; don't forward
		s.forwardToReplicas(args)
	}
	return reply
}

// forwardToReplicas queues a write for every replica. Caller holds rp.mu.
func (s *Server) forwardToReplicas(args []string) {
	rp := s.repl
	b := resp.BulkArray(args)
	rp.offset += int64(len(b))
	for conn, r := range rp.replicas {
		select {
		case r.out <- b:
		default:
			// The queue is full: this replica can't keep up. Never block the
			// master for one slow replica. Disconnect it instead (Redis does
			// the same); it will reconnect and do a full resync.
			log.Printf("replica %s is too slow, disconnecting", conn.RemoteAddr())
			conn.Close()
		}
	}
}

// serveReplica takes over a client connection that sent PSYNC. From here on
// the master only writes to it.
func (s *Server) serveReplica(conn net.Conn, reader *resp.Reader) {
	if !s.startFullResync(conn) {
		return
	}
	log.Printf("replica %s connected", conn.RemoteAddr())

	// A real Redis replica sends "REPLCONF ACK <offset>" every second. We
	// don't need them, but we keep reading so we notice when it disconnects.
	for {
		if _, err := reader.ReadCommand(); err != nil {
			break
		}
	}
	s.removeReplica(conn)
	log.Printf("replica %s disconnected", conn.RemoteAddr())
}

// startFullResync sends FULLRESYNC, the RDB file, and a snapshot of every
// key, then registers conn to receive future writes.
func (s *Server) startFullResync(conn net.Conn) bool {
	rp := s.repl
	// Hold rp.mu from snapshot to registration. Writes also need rp.mu (see
	// executeWrite), so each write lands either before the snapshot (and is
	// in it) or after registration (and is forwarded). Never both, never lost.
	rp.mu.Lock()
	defer rp.mu.Unlock()

	var snapshot bytes.Buffer
	for _, it := range s.store.Snapshot() {
		args := []string{"SET", it.Key, it.Value}
		if it.TTL > 0 {
			ms := (it.TTL + time.Millisecond - 1) / time.Millisecond // round up so it's never 0
			args = append(args, "PX", strconv.FormatInt(int64(ms), 10))
		}
		snapshot.Write(resp.BulkArray(args))
	}

	// Offsets let master and replica compare progress: equal numbers mean
	// the replica is caught up. The replica counts the snapshot's bytes like
	// any other command, so we tell it to start that many bytes early. Once
	// it has applied the snapshot, its offset equals ours exactly.
	start := rp.offset - int64(snapshot.Len())

	var buf bytes.Buffer
	buf.Write(resp.SimpleString(fmt.Sprintf("FULLRESYNC %s %d", rp.replID, start)))
	buf.Write(resp.RDB(emptyRDB))
	buf.Write(snapshot.Bytes())

	// Writes are paused while we send this, so don't wait forever on a
	// replica that isn't reading.
	conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := conn.Write(buf.Bytes())
	conn.SetWriteDeadline(time.Time{})
	if err != nil {
		log.Printf("full resync to %s failed: %v", conn.RemoteAddr(), err)
		return false
	}

	r := &replica{conn: conn, out: make(chan []byte, replicaQueueSize)}
	rp.replicas[conn] = r
	go r.sendLoop()
	return true
}

// sendLoop sends queued writes to one replica, in order. Each replica has
// its own goroutine and queue, so a slow replica only slows itself down.
func (r *replica) sendLoop() {
	for b := range r.out {
		if _, err := r.conn.Write(b); err != nil {
			// Closing makes serveReplica's read fail, which removes us and
			// closes r.out, which ends this loop.
			r.conn.Close()
		}
	}
}

func (s *Server) removeReplica(conn net.Conn) {
	rp := s.repl
	rp.mu.Lock()
	defer rp.mu.Unlock()
	if r, ok := rp.replicas[conn]; ok {
		delete(rp.replicas, conn)
		close(r.out)
	}
}

// ---------------------------------------------------------------------------
// Replica side
// ---------------------------------------------------------------------------

// followMaster keeps a replica connected to its master. If the link drops
// (master restarted, network blip), it waits a second and starts over with
// a fresh handshake and full resync.
func (s *Server) followMaster(myPort int) {
	for {
		err := s.syncWithMaster(myPort)

		s.repl.mu.Lock()
		s.repl.linkUp = false
		s.repl.mu.Unlock()

		select {
		case <-s.done:
			return // shutting down
		default:
		}
		log.Printf("master link: %v; retrying in 1s", err)
		select {
		case <-s.done:
			return
		case <-time.After(time.Second):
		}
	}
}

// syncWithMaster does one handshake + full resync and then applies the
// master's stream until the connection breaks.
func (s *Server) syncWithMaster(myPort int) error {
	rp := s.repl
	conn, err := net.DialTimeout("tcp", rp.masterAddr, 3*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()

	rp.mu.Lock()
	rp.masterConn = conn // so Close can interrupt us
	rp.mu.Unlock()
	select {
	case <-s.done:
		return errors.New("shutting down")
	default:
	}

	r := resp.NewReader(conn)

	// 1. Handshake. A deadline stops a dead master from hanging us here.
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	for _, cmd := range [][]string{
		{"PING"},
		{"REPLCONF", "listening-port", strconv.Itoa(myPort)},
		{"REPLCONF", "capa", "psync2"},
	} {
		if _, err := conn.Write(resp.BulkArray(cmd)); err != nil {
			return err
		}
		if _, err := r.ReadSimpleString(); err != nil {
			return fmt.Errorf("handshake %s: %w", cmd[0], err)
		}
	}
	if _, err := conn.Write(resp.BulkArray([]string{"PSYNC", "?", "-1"})); err != nil {
		return err
	}
	line, err := r.ReadSimpleString() // "FULLRESYNC <replid> <offset>"
	if err != nil {
		return fmt.Errorf("handshake PSYNC: %w", err)
	}
	f := strings.Fields(line)
	if len(f) != 3 || f[0] != "FULLRESYNC" {
		return fmt.Errorf("unexpected PSYNC reply %q", line)
	}
	offset, _ := strconv.ParseInt(f[2], 10, 64)

	// 2. Full resync. We don't parse RDB files: our master's is empty and
	// the data follows as commands. A real Redis master's keys would be in
	// this file, so against real Redis we only get writes made from now on.
	rdb, err := r.ReadRDB()
	if err != nil {
		return fmt.Errorf("reading RDB: %w", err)
	}
	conn.SetDeadline(time.Time{}) // streaming may be idle for a long time

	s.store.Flush() // drop anything from before, so we hold exactly the master's data
	rp.mu.Lock()
	rp.replID = f[1] // a replica reports its master's dataset ID, like Redis
	rp.offset = offset
	rp.linkUp = true
	rp.mu.Unlock()
	log.Printf("synced with master %s (RDB %d bytes)", rp.masterAddr, len(rdb))

	// 3. Stream: apply each command the master forwards.
	for {
		args, err := r.ReadCommand()
		if err != nil {
			return err
		}
		if len(args) > 0 {
			s.applyFromMaster(conn, args)
		}
	}
}

// applyFromMaster runs one command from the master's stream. Replies are
// thrown away: the master isn't waiting for them.
func (s *Server) applyFromMaster(conn net.Conn, args []string) {
	rp := s.repl
	name := strings.ToUpper(args[0])

	if name == "REPLCONF" && len(args) >= 2 && strings.EqualFold(args[1], "GETACK") {
		// "How far have you got?" The one message a replica answers.
		rp.mu.Lock()
		off := rp.offset
		rp.mu.Unlock()
		conn.Write(resp.BulkArray([]string{"REPLCONF", "ACK", strconv.FormatInt(off, 10)}))
	} else if cmd, ok := commands[name]; ok {
		// Call run directly, not execute: execute would refuse the write
		// with READONLY. Only the master is allowed to change a replica.
		cmd.run(s, args[1:])
	}

	rp.mu.Lock()
	rp.offset += int64(len(resp.BulkArray(args)))
	rp.mu.Unlock()
}

// closeMasterLink interrupts a replica's link to its master on shutdown.
func (r *replication) closeMasterLink() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.masterConn != nil {
		r.masterConn.Close()
	}
}

// ---------------------------------------------------------------------------

// info is the "# Replication" section of INFO. Field names match real Redis
// (including "slave", which Redis still prints) so existing tools can read it.
func (r *replication) info() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	lines := []string{"# Replication"}
	if r.isReplica() {
		host, port, _ := net.SplitHostPort(r.masterAddr)
		status := "down"
		if r.linkUp {
			status = "up"
		}
		lines = append(lines, "role:slave", "master_host:"+host, "master_port:"+port,
			"master_link_status:"+status)
	} else {
		lines = append(lines, "role:master", fmt.Sprintf("connected_slaves:%d", len(r.replicas)))
	}
	lines = append(lines,
		"master_replid:"+r.replID,
		fmt.Sprintf("master_repl_offset:%d", r.offset),
	)
	return strings.Join(lines, "\r\n") + "\r\n"
}

func randomID() string {
	b := make([]byte, 20)
	rand.Read(b) // crypto/rand never fails on supported platforms
	return hex.EncodeToString(b)
}
