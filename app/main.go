// main.go is the entry point: it builds a Server and starts it.
package main

import "log"

func main() {
	// 6379 is the port Redis listens on by default, so redis-cli finds us
	// without any flags.
	srv := NewServer(":6379")
	log.Fatal(srv.ListenAndServe())
}
