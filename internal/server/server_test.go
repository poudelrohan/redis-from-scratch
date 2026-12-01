package server

// End-to-end tests: start a real server on a random port and talk to it
// over TCP, exactly like redis-cli would.

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/poudelrohan/redis-from-scratch/internal/resp"
)

// startServer runs a master on a free port and returns its address.
func startServer(t *testing.T) string {
	return startServerWith(t, Config{})
}

// startServerWith runs a server with cfg on a free port (cfg.Addr is ignored).
func startServerWith(t *testing.T, cfg Config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0") // port 0 = "pick any free port"
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addr = ln.Addr().String()
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() {
		ln.Close()
		srv.Close()
	})
	return ln.Addr().String()
}

type testClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	// A deadline turns "the server hung" into a test failure, not a stuck test.
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { conn.Close() })
	return &testClient{t: t, conn: conn, br: bufio.NewReader(conn)}
}

// do sends one command and returns the raw reply, e.g. "+PONG\r\n".
// It uses t.Errorf (not Fatal) so it is safe to call from other goroutines.
func (c *testClient) do(args ...string) string {
	if _, err := c.conn.Write(resp.BulkArray(args)); err != nil {
		c.t.Errorf("write %q: %v", args, err)
		return ""
	}
	reply, err := readReply(c.br)
	if err != nil {
		c.t.Errorf("read reply to %q: %v", args, err)
	}
	return reply
}

// readReply reads one complete RESP reply and returns its raw bytes.
func readReply(br *bufio.Reader) (string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", err
	}
	switch line[0] {
	case '+', '-', ':':
		return line, nil
	case '$':
		n, _ := strconv.Atoi(line[1 : len(line)-2])
		if n < 0 {
			return line, nil
		}
		buf := make([]byte, n+2)
		_, err := io.ReadFull(br, buf)
		return line + string(buf), err
	case '*':
		n, _ := strconv.Atoi(line[1 : len(line)-2])
		out := line
		for i := 0; i < n; i++ {
			item, err := readReply(br)
			if err != nil {
				return out, err
			}
			out += item
		}
		return out, nil
	}
	return line, fmt.Errorf("unknown reply type %q", line)
}

func TestCommandsOverTCP(t *testing.T) {
	c := dial(t, startServer(t))
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "+PONG\r\n"},
		{[]string{"ping"}, "+PONG\r\n"}, // case-insensitive
		{[]string{"ECHO", "hi there"}, "$8\r\nhi there\r\n"},
		{[]string{"GET", "k"}, "$-1\r\n"},
		{[]string{"SET", "k", "v"}, "+OK\r\n"},
		{[]string{"GET", "k"}, "$1\r\nv\r\n"},
		{[]string{"SET", "k", "w", "NX"}, "$-1\r\n"},
		{[]string{"EXISTS", "k", "nope"}, ":1\r\n"},
		{[]string{"DEL", "k"}, ":1\r\n"},
		{[]string{"TTL", "k"}, ":-2\r\n"},
		{[]string{"SET", "k", "v", "EX", "100"}, "+OK\r\n"},
		{[]string{"TTL", "k"}, ":100\r\n"},
		{[]string{"SET", "k", "v", "PX", "-1"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"NOPE"}, "-ERR unknown command 'NOPE'\r\n"},
		{[]string{"GET"}, "-ERR wrong number of arguments for 'get' command\r\n"},
	}
	for _, s := range steps {
		if got := c.do(s.args...); got != s.want {
			t.Errorf("%q: got %q, want %q", s.args, got, s.want)
		}
	}
}

func TestExpiryOverTCP(t *testing.T) {
	c := dial(t, startServer(t))
	c.do("SET", "k", "v", "PX", "50")
	if got := c.do("GET", "k"); got != "$1\r\nv\r\n" {
		t.Fatalf("before expiry: got %q", got)
	}
	time.Sleep(100 * time.Millisecond)
	if got := c.do("GET", "k"); got != "$-1\r\n" {
		t.Fatalf("after expiry: got %q, want nil", got)
	}
}

// 50 clients, each on its own connection, all at once. Each must see its
// own writes.
func TestManyClientsAtOnce(t *testing.T) {
	addr := startServer(t)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		c := dial(t, addr)
		wg.Go(func() {
			k, v := "key"+strconv.Itoa(i), "val"+strconv.Itoa(i)
			for j := 0; j < 20; j++ {
				c.do("SET", k, v)
				if got := c.do("GET", k); got != string(resp.BulkString(v)) {
					t.Errorf("client %d: got %q", i, got)
					return
				}
			}
		})
	}
	wg.Wait()
}

// The resume claim, tested directly: a client that stops halfway through
// a command must not stop anyone else from being served.
func TestSlowClientDoesNotBlockOthers(t *testing.T) {
	addr := startServer(t)
	slow := dial(t, addr)
	slow.conn.Write([]byte("*1\r\n$4\r\nPI")) // half a PING, then silence

	fast := dial(t, addr)
	fast.conn.SetDeadline(time.Now().Add(time.Second))
	if got := fast.do("PING"); got != "+PONG\r\n" {
		t.Fatalf("fast client got %q while slow client was stalled", got)
	}

	// And the slow client still gets its answer once it finishes.
	slow.conn.Write([]byte("NG\r\n"))
	if got, _ := readReply(slow.br); got != "+PONG\r\n" {
		t.Fatalf("slow client got %q", got)
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	c := dial(t, startServer(t))
	c.conn.Write([]byte("*x\r\n"))
	if got, _ := readReply(c.br); got != "-ERR Protocol error: invalid multibulk length\r\n" {
		t.Fatalf("got %q", got)
	}
	if _, err := c.br.ReadByte(); err != io.EOF {
		t.Fatalf("connection still open after protocol error (err=%v)", err)
	}
}
