// replication.go: master-replica replication.
//
// A server is a master unless it was started with --replicaof "host port",
// in which case it is a read-only replica that copies that master.
package server

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"sync"
)

type replication struct {
	// replID names this master's dataset: 40 random hex characters, made
	// fresh at every start. A replica learns it during the handshake.
	replID string

	// masterAddr is the master we copy, as "host:port". Empty on a master.
	masterAddr string

	mu sync.Mutex // guards everything below

	// offset counts the bytes of write commands in the replication stream:
	// bytes sent to replicas on a master, bytes applied on a replica.
	offset int64
}

// newReplication parses --replicaof ("host port", the same format Redis uses).
func newReplication(replicaOf string) (*replication, error) {
	r := &replication{replID: randomID()}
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

// info is the "# Replication" section of INFO. Field names match real Redis
// (including "slave", which Redis still prints) so existing tools can read it.
func (r *replication) info() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	lines := []string{"# Replication"}
	if r.isReplica() {
		host, port, _ := net.SplitHostPort(r.masterAddr)
		lines = append(lines, "role:slave", "master_host:"+host, "master_port:"+port)
	} else {
		lines = append(lines, "role:master")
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
