// store.go is the database itself: a map from key to value, shared by
// every client goroutine and protected by a lock.
package main

import "sync"

// Store is safe to use from many goroutines at once.
//
// Why a lock? Every client runs on its own goroutine, and they all touch the
// same map. Go maps are not safe for concurrent use: two goroutines writing
// at once can corrupt the map, and the runtime will crash the program with
// "concurrent map writes". The lock makes each operation happen whole.
//
// Why RWMutex and not a plain Mutex? Caches are read far more than they are
// written. RLock lets any number of GETs run at the same time; Lock (for
// SET/DEL) waits until it's alone. A plain Mutex would line up the reads too.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewStore() *Store {
	return &Store{data: make(map[string]string)}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Set stores value under key. With onlyIfMissing (SET ... NX) it does nothing
// if the key already exists, and returns false.
//
// The existence check and the write happen under ONE lock. If we checked
// with Get and then called a separate write, two clients could both see
// "missing" and both write: a check-then-act race.
func (s *Store) Set(key, value string, onlyIfMissing bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if onlyIfMissing {
		if _, ok := s.data[key]; ok {
			return false
		}
	}
	s.data[key] = value
	return true
}

// Delete removes the keys and returns how many actually existed.
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			delete(s.data, k)
			n++
		}
	}
	return n
}

// Exists counts how many of the keys exist. Like Redis, a key named twice
// counts twice.
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			n++
		}
	}
	return n
}
