package resp

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadCommand(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"array", "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", []string{"SET", "foo", "bar"}},
		{"empty bulk string", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", []string{"ECHO", ""}},
		{"value containing CRLF", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", []string{"ECHO", "a\r\nb"}},
		{"inline", "PING\r\n", []string{"PING"}},
		{"inline with extra spaces", "SET  foo   bar\r\n", []string{"SET", "foo", "bar"}},
		{"blank line", "\r\n", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// OneByteReader hands over a single byte per Read: the worst
			// case TCP can give us. Passing it proves the parser never
			// assumes a command arrives in one piece.
			readers := []io.Reader{
				strings.NewReader(tt.in),
				iotest.OneByteReader(strings.NewReader(tt.in)),
			}
			for _, r := range readers {
				got, err := NewReader(r).ReadCommand()
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !slices.Equal(got, tt.want) {
					t.Fatalf("got %q, want %q", got, tt.want)
				}
			}
		})
	}
}

// Clients may "pipeline": send several commands without waiting for replies.
// They land in our buffer together and must come out one at a time.
func TestReadCommandPipelined(t *testing.T) {
	r := NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"))
	for _, want := range [][]string{{"PING"}, {"GET", "k"}} {
		got, err := r.ReadCommand()
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %q, %v; want %q", got, err, want)
		}
	}
	if _, err := r.ReadCommand(); err != io.EOF {
		t.Fatalf("got %v at end of input, want io.EOF", err)
	}
}

func TestReadCommandProtocolErrors(t *testing.T) {
	tests := map[string]string{
		"bad array length":  "*x\r\n",
		"negative length":   "*-5\r\n",
		"not a bulk string": "*1\r\n:5\r\n",
		"bulk too long":     "*1\r\n$999999999999\r\n",
		"bulk missing CRLF": "*1\r\n$3\r\nfooX\r\n",
		"LF without CR":     "PING\n",
	}
	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := NewReader(strings.NewReader(in)).ReadCommand()
			if _, ok := errors.AsType[ProtocolError](err); !ok {
				t.Fatalf("got %v, want a ProtocolError", err)
			}
		})
	}
}

// A client that hangs up halfway through a command is a disconnect, not bad
// input: we should get an EOF error, not a ProtocolError.
func TestReadCommandTruncated(t *testing.T) {
	for _, in := range []string{"*2\r\n$3\r\nGET\r\n", "*1\r\n$3\r\nfo"} {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%q: got %v, want EOF", in, err)
		}
	}
}

func TestEncoders(t *testing.T) {
	tests := []struct {
		got, want string
	}{
		{string(SimpleString("OK")), "+OK\r\n"},
		{string(Error("ERR nope")), "-ERR nope\r\n"},
		{string(Integer(-2)), ":-2\r\n"},
		{string(BulkString("")), "$0\r\n\r\n"},
		{string(BulkString("héllo")), "$6\r\nhéllo\r\n"}, // length is bytes, not characters
		{string(NullBulk), "$-1\r\n"},
		{string(BulkArray([]string{"SET", "k", "v"})), "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("got %q, want %q", tt.got, tt.want)
		}
	}
}

// Encoding a command and parsing it back must give the same command.
// Replication depends on this: the master encodes, the replica parses.
func TestBulkArrayRoundTrip(t *testing.T) {
	cmd := []string{"SET", "key with spaces", "line1\r\nline2", ""}
	got, err := NewReader(strings.NewReader(string(BulkArray(cmd)))).ReadCommand()
	if err != nil || !slices.Equal(got, cmd) {
		t.Fatalf("got %q, %v; want %q", got, err, cmd)
	}
}

func TestHandshakeReaders(t *testing.T) {
	r := NewReader(strings.NewReader("+FULLRESYNC abc 0\r\n" + string(RDB([]byte("REDIS\r\n\x00"))) + "-ERR no\r\n"))
	if s, err := r.ReadSimpleString(); err != nil || s != "FULLRESYNC abc 0" {
		t.Fatalf("simple string: got %q, %v", s, err)
	}
	// The RDB bytes may contain \r\n and zero bytes; the length prefix is
	// what tells us where it ends.
	if b, err := r.ReadRDB(); err != nil || string(b) != "REDIS\r\n\x00" {
		t.Fatalf("rdb: got %q, %v", b, err)
	}
	if _, err := r.ReadSimpleString(); err == nil || err.Error() != "ERR no" {
		t.Fatalf("error reply: got %v", err)
	}
}
