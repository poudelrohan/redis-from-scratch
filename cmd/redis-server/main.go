// Command redis-server is the entry point: it builds a Server and starts it.
package main

import (
	"log"

	"github.com/poudelrohan/redis-from-scratch/internal/server"
)

func main() {
	// 6379 is the port Redis listens on by default, so redis-cli finds us
	// without any flags.
	srv := server.New(":6379")
	log.Fatal(srv.ListenAndServe())
}
