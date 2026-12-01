// Package store is the database itself: a map from key to value, shared by
// every client goroutine and protected by a lock. Keys can expire.
package store

import (
	"sync"
	"time"
)

// entry is one value in the store. expiresAt is the zero time.Time when the
// key never expires.
//
// We store an absolute deadline ("expires at 10:00:05.250"), not a countdown
// ("expires in 1500 ms"), so nothing has to tick each key down. A key is
// expired the moment the clock passes its deadline.
type entry struct {
	value     string
	expiresAt time.Time
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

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
//
// How do keys expire? Two ways, the same as real Redis:
//  1. Lazily: every read checks the deadline and treats an expired key as
//     missing (and deletes it).
//  2. Actively: a background goroutine sweeps the map every 100 ms. Without
//     it, a key that expires and is never read again would sit in memory
//     forever.
type Store struct {
	mu   sync.RWMutex
	data map[string]entry

	// now is the clock. It's time.Now in production; tests swap in a fake
	// clock so they can "wait" 10 seconds instantly and never flake.
	now func() time.Time
}

func New() *Store {
	return &Store{data: make(map[string]entry), now: time.Now}
}

// Get returns the value for key, or false if it is missing or expired.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return "", false
	}
	if e.expired(s.now()) {
		s.deleteIfExpired(key)
		return "", false
	}
	return e.value, true
}

// deleteIfExpired is the "lazy" half of expiry. We had to drop the read lock
// before taking the write lock (Go can't upgrade a lock), so another client
// may have SET a fresh value for this key in that gap. We check again under
// the write lock so we never delete a value that is still live.
func (s *Store) deleteIfExpired(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.data[key]; ok && e.expired(s.now()) {
		delete(s.data, key)
	}
}

// Set stores value under key. ttl == 0 means "never expire"; a new SET
// without a ttl also clears any old expiry, like Redis.
// With onlyIfMissing (SET ... NX) it does nothing if the key already exists,
// and returns false.
//
// The existence check and the write happen under ONE lock. If we checked
// with Get and then called a separate write, two clients could both see
// "missing" and both write: a check-then-act race.
func (s *Store) Set(key, value string, ttl time.Duration, onlyIfMissing bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if onlyIfMissing {
		if e, ok := s.data[key]; ok && !e.expired(now) {
			return false
		}
	}
	e := entry{value: value}
	if ttl > 0 {
		e.expiresAt = now.Add(ttl)
	}
	s.data[key] = e
	return true
}

// Delete removes the keys and returns how many actually existed.
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	n := 0
	for _, k := range keys {
		if e, ok := s.data[k]; ok {
			delete(s.data, k)
			if !e.expired(now) { // an expired key already counts as gone
				n++
			}
		}
	}
	return n
}

// Exists counts how many of the keys exist. Like Redis, a key named twice
// counts twice.
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.now()
	n := 0
	for _, k := range keys {
		if e, ok := s.data[k]; ok && !e.expired(now) {
			n++
		}
	}
	return n
}

// TTL returns how long key has left. Following Redis, the second result is
// -2 if the key doesn't exist and -1 if it exists with no expiry; otherwise
// it is 0 and the duration is the time remaining.
func (s *Store) TTL(key string) (time.Duration, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.now()
	e, ok := s.data[key]
	if !ok || e.expired(now) {
		return 0, -2
	}
	if e.expiresAt.IsZero() {
		return 0, -1
	}
	return e.expiresAt.Sub(now), 0
}

// Item is one key in a Snapshot. TTL is the time left, or 0 if the key
// never expires.
type Item struct {
	Key, Value string
	TTL        time.Duration
}

// Snapshot returns every live key. A master sends this to a new replica.
func (s *Store) Snapshot() []Item {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.now()
	items := make([]Item, 0, len(s.data))
	for k, e := range s.data {
		if e.expired(now) {
			continue
		}
		it := Item{Key: k, Value: e.value}
		if !e.expiresAt.IsZero() {
			it.TTL = e.expiresAt.Sub(now)
		}
		items = append(items, it)
	}
	return items
}

// Flush deletes every key. A replica does this before loading a full resync,
// so it ends up with exactly the master's data and nothing left over.
func (s *Store) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]entry)
}

// DeleteExpired is the "active" half of expiry: remove every expired key.
// It returns how many it removed.
//
// Tradeoff: this scans the whole map while holding the write lock, so with
// millions of keys it would pause clients. Real Redis instead samples 20
// random keys that have a TTL and repeats only if over 25% were expired.
// A full scan is simpler and fine at this size.
func (s *Store) DeleteExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	n := 0
	for k, e := range s.data {
		if e.expired(now) {
			delete(s.data, k) // deleting while ranging over a map is safe in Go
			n++
		}
	}
	return n
}

// StartSweeper runs DeleteExpired every interval on its own goroutine until
// stop is closed.
func (s *Store) StartSweeper(interval time.Duration, stop <-chan struct{}) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				s.DeleteExpired()
			case <-stop:
				return
			}
		}
	}()
}
