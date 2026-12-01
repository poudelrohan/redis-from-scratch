// commands.go maps command names to the functions that run them.
// Each handler gets the arguments after the command name and returns the
// RESP bytes to send back.
package main

import (
	"fmt"
	"strings"
)

type handler func(s *Server, args []string) []byte

// A lookup table instead of a long switch: adding a command is one line here
// plus one function below.
var commands = map[string]handler{
	"PING":    cmdPing,
	"ECHO":    cmdEcho,
	"COMMAND": cmdCommand,
	"SET":     cmdSet,
	"GET":     cmdGet,
	"DEL":     cmdDel,
	"EXISTS":  cmdExists,
}

// execute runs one parsed command, e.g. ["SET", "foo", "bar"].
func (s *Server) execute(args []string) []byte {
	// Redis command names are case-insensitive: "set", "SET", "Set" all work.
	name := strings.ToUpper(args[0])
	h, ok := commands[name]
	if !ok {
		return errorReply(fmt.Sprintf("ERR unknown command '%s'", args[0]))
	}
	return h(s, args[1:])
}

func wrongArgs(cmd string) []byte {
	return errorReply(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
}

// PING -> PONG.  PING hello -> "hello".
func cmdPing(s *Server, args []string) []byte {
	switch len(args) {
	case 0:
		return simpleString("PONG")
	case 1:
		return bulkString(args[0])
	default:
		return wrongArgs("ping")
	}
}

// ECHO hello -> "hello".
func cmdEcho(s *Server, args []string) []byte {
	if len(args) != 1 {
		return wrongArgs("echo")
	}
	return bulkString(args[0])
}

// COMMAND: interactive redis-cli sends "COMMAND DOCS" on startup to get
// help text. We have none, so we answer with an empty array.
func cmdCommand(s *Server, args []string) []byte {
	return []byte("*0\r\n")
}

// SET key value [NX]
// NX = only set if the key does not exist yet (used for simple locks).
func cmdSet(s *Server, args []string) []byte {
	if len(args) < 2 {
		return wrongArgs("set")
	}
	key, value := args[0], args[1]
	nx := false
	for _, opt := range args[2:] {
		switch strings.ToUpper(opt) {
		case "NX":
			nx = true
		default:
			return errorReply("ERR syntax error")
		}
	}
	if !s.store.Set(key, value, nx) {
		return nullBulk // NX and the key already existed
	}
	return simpleString("OK")
}

// GET key -> the value, or (nil) if the key is missing.
func cmdGet(s *Server, args []string) []byte {
	if len(args) != 1 {
		return wrongArgs("get")
	}
	v, ok := s.store.Get(args[0])
	if !ok {
		return nullBulk
	}
	return bulkString(v)
}

// DEL key [key ...] -> how many keys were removed.
func cmdDel(s *Server, args []string) []byte {
	if len(args) == 0 {
		return wrongArgs("del")
	}
	return integer(s.store.Delete(args...))
}

// EXISTS key [key ...] -> how many of the keys exist.
func cmdExists(s *Server, args []string) []byte {
	if len(args) == 0 {
		return wrongArgs("exists")
	}
	return integer(s.store.Exists(args...))
}
