// Package resp reads and writes RESP (REdis Serialization Protocol), the text
// format that redis-cli and every Redis client library speak over TCP.
//
// Every value starts with a one-byte type marker, and every line ends in \r\n:
//
//	+OK\r\n               simple string
//	-ERR oops\r\n         error
//	:42\r\n               Integer
//	$3\r\nfoo\r\n         bulk string: a length, then exactly that many bytes
//	$-1\r\n               null bulk string (GET on a missing key)
//	*2\r\n...             array: a count, then that many values
//
// Clients always send a command as an array of bulk strings, so
// "SET foo bar" arrives as:
//
//	*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
//
// Bulk strings carry their length up front, so values may contain any bytes,
// including \r\n, and the reader never has to scan the data for a terminator.
package resp

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"strings"
)

// Redis refuses bulk strings over 512 MB. Without a cap, a client could send
// "$99999999999" and make us try to allocate that much memory.
const maxBulkLen = 512 * 1024 * 1024

// ProtocolError means the client sent bytes that are not valid RESP.
// The server reports it and closes the connection, as real Redis does,
// because once the framing is wrong we can't find where the next command starts.
type ProtocolError string

func (e ProtocolError) Error() string { return "Protocol error: " + string(e) }

// Reader turns a byte stream into commands.
//
// Why bufio? TCP is a stream of bytes, not of messages. One conn.Read may
// return half a command, or three commands at once. bufio.Reader keeps the
// leftovers between calls, so we can ask for "one line" or "exactly N bytes"
// and get exactly that.
type Reader struct {
	br *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReader(r)}
}

// ReadCommand reads one whole command, e.g. ["SET", "foo", "bar"].
// It returns io.EOF when the client disconnects cleanly.
func (r *Reader) ReadCommand() ([]string, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if line == "" {
		return []string{}, nil // blank line: ignore it, like Redis
	}

	// "Inline" commands: plain text like "PING" typed into nc or telnet.
	// Not needed for redis-cli, but handy for poking at the server by hand.
	if line[0] != '*' {
		return strings.Fields(line), nil
	}

	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, ProtocolError("invalid multibulk length")
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		s, err := r.readBulkString()
		if err != nil {
			return nil, err
		}
		args = append(args, s)
	}
	return args, nil
}

// ReadSimpleString reads a "+text" reply and returns "text". A "-error"
// reply comes back as a Go error. A replica uses this during its handshake.
func (r *Reader) ReadSimpleString() (string, error) {
	line, err := r.readLine()
	if err != nil {
		return "", err
	}
	switch {
	case strings.HasPrefix(line, "+"):
		return line[1:], nil
	case strings.HasPrefix(line, "-"):
		return "", errors.New(line[1:])
	}
	return "", ProtocolError("expected '+'")
}

// ReadRDB reads the snapshot file a master sends after FULLRESYNC. It is
// framed like a bulk string ("$<len>\r\n<bytes>") but, unlike one, has no
// \r\n after the bytes.
func (r *Reader) ReadRDB() ([]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if line == "" || line[0] != '$' {
		return nil, ProtocolError("expected '$' before RDB")
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 || n > maxBulkLen {
		return nil, ProtocolError("invalid RDB length")
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// readBulkString reads "$<len>\r\n<len bytes>\r\n" and returns the bytes.
func (r *Reader) readBulkString() (string, error) {
	line, err := r.readLine()
	if err != nil {
		return "", err
	}
	if line == "" || line[0] != '$' {
		return "", ProtocolError("expected '$'")
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 || n > maxBulkLen {
		return "", ProtocolError("invalid bulk length")
	}

	// io.ReadFull keeps reading until it has all n+2 bytes, even if they
	// arrive across several TCP packets. A plain Read could return fewer.
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return "", err
	}
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return "", ProtocolError("bulk string not terminated by CRLF")
	}
	return string(buf[:n]), nil
}

// readLine reads up to and including "\r\n" and returns the line without it.
func (r *Reader) readLine() (string, error) {
	line, err := r.br.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", ProtocolError("line not terminated by CRLF")
	}
	return line[:len(line)-2], nil
}

// ---- Encoders: build the bytes we send back. ----

func SimpleString(s string) []byte {
	return []byte("+" + s + "\r\n")
}

// Error's message should start with an error code like "ERR" or
// "WRONGTYPE"; clients show it as "(error) ERR ...".
func Error(msg string) []byte {
	return []byte("-" + msg + "\r\n")
}

func Integer(n int) []byte {
	return []byte(":" + strconv.Itoa(n) + "\r\n")
}

func BulkString(s string) []byte {
	return []byte("$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n")
}

// NullBulk is how Redis says "no value", e.g. GET on a missing key.
// redis-cli prints it as (nil).
var NullBulk = []byte("$-1\r\n")

// BulkArray encodes a list of strings as a RESP array of bulk strings.
// This is the same shape clients use to send commands, so it's also how a
// master forwards a command to its replicas.
func BulkArray(items []string) []byte {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(items)) + "\r\n")
	for _, s := range items {
		b.WriteString("$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n")
	}
	return []byte(b.String())
}

// RDB frames a snapshot file for sending after FULLRESYNC (see ReadRDB).
func RDB(file []byte) []byte {
	return append([]byte("$"+strconv.Itoa(len(file))+"\r\n"), file...)
}
