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
