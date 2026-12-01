// commands.go maps command names to the functions that run them.
// Each handler gets the arguments after the command name and returns the
// RESP bytes to send back.
package server

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/poudelrohan/redis-from-scratch/internal/resp"
)

type command struct {
	run   func(s *Server, args []string) []byte
	write bool // changes data, so a master must forward it to replicas
}

// A lookup table instead of a long switch: adding a command is one line here
// plus one function below.
var commands = map[string]command{
	"PING":     {run: cmdPing},
	"ECHO":     {run: cmdEcho},
	"COMMAND":  {run: cmdCommand},
	"SET":      {run: cmdSet, write: true},
	"GET":      {run: cmdGet},
	"DEL":      {run: cmdDel, write: true},
	"EXISTS":   {run: cmdExists},
	"TTL":      {run: cmdTTL},
	"PTTL":     {run: cmdPTTL},
	"INFO":     {run: cmdInfo},
	"REPLCONF": {run: cmdReplconf},
}

// execute runs one parsed command from a client, e.g. ["SET", "foo", "bar"].
func (s *Server) execute(args []string) []byte {
	// Redis command names are case-insensitive: "set", "SET", "Set" all work.
	name := strings.ToUpper(args[0])
	cmd, ok := commands[name]
	if !ok {
		return resp.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
	}
	if cmd.write {
		return s.executeWrite(cmd, args) // replication.go
	}
	return cmd.run(s, args[1:])
}

func wrongArgs(cmd string) []byte {
	return resp.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
}

// PING -> PONG.  PING hello -> "hello".
func cmdPing(s *Server, args []string) []byte {
	switch len(args) {
	case 0:
		return resp.SimpleString("PONG")
	case 1:
		return resp.BulkString(args[0])
	default:
		return wrongArgs("ping")
	}
}

// ECHO hello -> "hello".
func cmdEcho(s *Server, args []string) []byte {
	if len(args) != 1 {
		return wrongArgs("echo")
	}
	return resp.BulkString(args[0])
}

// COMMAND: interactive redis-cli sends "COMMAND DOCS" on startup to get
// help text. We have none, so we answer with an empty array.
func cmdCommand(s *Server, args []string) []byte {
	return []byte("*0\r\n")
}

// SET key value [NX] [EX seconds | PX milliseconds]
// NX = only set if the key does not exist yet (used for simple locks).
// EX / PX = expire the key after that many seconds / milliseconds.
func cmdSet(s *Server, args []string) []byte {
	if len(args) < 2 {
		return wrongArgs("set")
	}
	key, value := args[0], args[1]
	nx := false
	var ttl time.Duration
	for i := 2; i < len(args); i++ {
		switch opt := strings.ToUpper(args[i]); opt {
		case "NX":
			nx = true
		case "EX", "PX":
			if ttl != 0 || i+1 >= len(args) {
				return resp.Error("ERR syntax error")
			}
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil {
				return resp.Error("ERR value is not an resp.Integer or out of range")
			}
			unit := time.Second
			if opt == "PX" {
				unit = time.Millisecond
			}
			// Reject <= 0, and anything so big that n*unit would overflow.
			if n <= 0 || n > int64(math.MaxInt64/unit) {
				return resp.Error("ERR invalid expire time in 'set' command")
			}
			ttl = time.Duration(n) * unit
			i++ // skip the number we just read
		default:
			return resp.Error("ERR syntax error")
		}
	}
	if !s.store.Set(key, value, ttl, nx) {
		return resp.NullBulk // NX and the key already existed
	}
	return resp.SimpleString("OK")
}

// GET key -> the value, or (nil) if the key is missing.
func cmdGet(s *Server, args []string) []byte {
	if len(args) != 1 {
		return wrongArgs("get")
	}
	v, ok := s.store.Get(args[0])
	if !ok {
		return resp.NullBulk
	}
	return resp.BulkString(v)
}

// DEL key [key ...] -> how many keys were removed.
func cmdDel(s *Server, args []string) []byte {
	if len(args) == 0 {
		return wrongArgs("del")
	}
	return resp.Integer(s.store.Delete(args...))
}

// EXISTS key [key ...] -> how many of the keys exist.
func cmdExists(s *Server, args []string) []byte {
	if len(args) == 0 {
		return wrongArgs("exists")
	}
	return resp.Integer(s.store.Exists(args...))
}

// TTL key -> seconds left. -1 = no expiry, -2 = no such key.
func cmdTTL(s *Server, args []string) []byte {
	return ttlReply(s, args, "ttl", time.Second)
}

// PTTL key -> milliseconds left. -1 = no expiry, -2 = no such key.
func cmdPTTL(s *Server, args []string) []byte {
	return ttlReply(s, args, "pttl", time.Millisecond)
}

func ttlReply(s *Server, args []string, name string, unit time.Duration) []byte {
	if len(args) != 1 {
		return wrongArgs(name)
	}
	left, code := s.store.TTL(args[0])
	if code != 0 {
		return resp.Integer(code)
	}
	return resp.Integer(int((left + unit/2) / unit)) // round to nearest, like Redis
}

// INFO [section] -> server details as "field:value" lines. We only have the
// replication section, so that's what we return whatever section is asked for.
func cmdInfo(s *Server, args []string) []byte {
	return resp.BulkString(s.repl.info())
}

// REPLCONF ... -> OK. Part of a replica's handshake (listening-port, capa);
// we accept the settings and don't need to remember them.
func cmdReplconf(s *Server, args []string) []byte {
	return resp.SimpleString("OK")
}
