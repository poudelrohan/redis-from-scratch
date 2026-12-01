// Command redis-server is the entry point: it reads flags, builds a Server,
// and starts it.
//
//	redis-server                                    master on 6379
//	redis-server --port 6380 --replicaof "localhost 6379"   replica of it
package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/poudelrohan/redis-from-scratch/internal/server"
)

func main() {
	// 6379 is Redis's default port, so redis-cli finds us with no flags.
	port := flag.Int("port", 6379, "port to listen on")
	replicaOf := flag.String("replicaof", "", `copy this master, e.g. "localhost 6379"`)
	flag.Parse()

	srv, err := server.New(server.Config{
		Addr:      fmt.Sprintf(":%d", *port),
		ReplicaOf: *replicaOf,
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(srv.ListenAndServe())
}
