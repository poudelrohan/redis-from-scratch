package server

import (
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// startReplica runs a replica of the master at masterAddr.
func startReplica(t *testing.T, masterAddr string) string {
	t.Helper()
	host, port, _ := net.SplitHostPort(masterAddr)
	return startServerWith(t, Config{ReplicaOf: host + " " + port})
}

// waitFor polls cond until it's true. Replication is asynchronous, so a
// replica has the data "soon", not instantly.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReplication(t *testing.T) {
	masterAddr := startServer(t)
	master := dial(t, masterAddr)
	// These exist before any replica connects, so they must arrive through
	// the full-resync snapshot.
	master.do("SET", "before", "1")
	master.do("SET", "temp", "x", "EX", "100")

	// Two replicas, to show the master forwards to every one.
	replicas := []*testClient{
		dial(t, startReplica(t, masterAddr)),
		dial(t, startReplica(t, masterAddr)),
	}

	for i, r := range replicas {
		waitFor(t, "snapshot on replica "+strconv.Itoa(i), func() bool {
			return r.do("GET", "before") == "$1\r\n1\r\n"
		})
		if got := r.do("TTL", "temp"); got != ":100\r\n" && got != ":99\r\n" {
			t.Errorf("replica %d: TTL temp = %q; the expiry should come with the key", i, got)
		}
	}

	// Writes made after the handshake must stream through.
	master.do("SET", "after", "2")
	master.do("DEL", "before")
	for i, r := range replicas {
		waitFor(t, "stream on replica "+strconv.Itoa(i), func() bool {
			return r.do("GET", "after") == "$1\r\n2\r\n" && r.do("GET", "before") == "$-1\r\n"
		})
	}

	// Clients may not write to a replica.
	if got := replicas[0].do("SET", "x", "y"); !strings.HasPrefix(got, "-READONLY") {
		t.Errorf("SET on replica: got %q, want a READONLY error", got)
	}

	// INFO: roles, and matching offsets once the replica has caught up.
	mInfo := master.do("INFO", "replication")
	rInfo := replicas[0].do("INFO", "replication")
	for _, want := range []string{"role:master", "connected_slaves:2"} {
		if !strings.Contains(mInfo, want) {
			t.Errorf("master INFO missing %q:\n%s", want, mInfo)
		}
	}
	for _, want := range []string{"role:slave", "master_link_status:up"} {
		if !strings.Contains(rInfo, want) {
			t.Errorf("replica INFO missing %q:\n%s", want, rInfo)
		}
	}
	if a, b := infoField(mInfo, "master_repl_offset"), infoField(rInfo, "master_repl_offset"); a != b {
		t.Errorf("offsets differ: master %s, replica %s", a, b)
	}
	if a, b := infoField(mInfo, "master_replid"), infoField(rInfo, "master_replid"); a != b {
		t.Errorf("replica reports replid %s, master is %s", b, a)
	}
}

// Many clients write the same key at once. The replica must end up with the
// same final value as the master.
//
// Honest note: the bug this guards against (apply and forward not being one
// atomic step, see executeWrite) has a window of a few hundred nanoseconds.
// With that lock removed, this test still passed 30 runs out of 30. The
// guarantee comes from the lock by design. This test checks the normal path.
func TestReplicationKeepsWriteOrder(t *testing.T) {
	masterAddr := startServer(t)
	replica := dial(t, startReplica(t, masterAddr))
	waitFor(t, "replica link up", func() bool {
		return strings.Contains(replica.do("INFO"), "master_link_status:up")
	})

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		c := dial(t, masterAddr)
		wg.Go(func() {
			for i := 0; i < 100; i++ {
				c.do("SET", "k", strconv.Itoa(g*1000+i))
			}
		})
	}
	wg.Wait()

	final := dial(t, masterAddr).do("GET", "k")
	waitFor(t, "replica to match master's final value "+final, func() bool {
		return replica.do("GET", "k") == final
	})
}

// A replica connects while a client is busy writing. Every write must reach
// it: either inside the snapshot or in the stream after it (see
// startFullResync for the lock that makes the handoff seamless).
func TestNoWriteLostDuringFullResync(t *testing.T) {
	masterAddr := startServer(t)
	writer := dial(t, masterAddr)
	const n = 500

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < n; i++ {
			writer.do("SET", "k"+strconv.Itoa(i), "v")
		}
	}()
	time.Sleep(2 * time.Millisecond) // let the writer get going first
	replica := dial(t, startReplica(t, masterAddr))
	<-done

	keys := make([]string, n)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i)
	}
	want := ":" + strconv.Itoa(n) + "\r\n"
	waitFor(t, "all keys on replica", func() bool {
		return replica.do(append([]string{"EXISTS"}, keys...)...) == want
	})
}

// infoField pulls "value" out of a "name:value" line in an INFO reply.
func infoField(info, name string) string {
	for _, line := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(line, name+":"); ok {
			return v
		}
	}
	return ""
}
