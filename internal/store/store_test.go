package store

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestStore returns a store whose clock only moves when the test moves it,
// so expiry tests run instantly and never flake.
func newTestStore() (*Store, *time.Time) {
	s := New()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	return s, &now
}

func TestSetGet(t *testing.T) {
	s, _ := newTestStore()
	if _, ok := s.Get("k"); ok {
		t.Fatal("empty store returned a value")
	}
	s.Set("k", "v1", 0, false)
	s.Set("k", "v2", 0, false) // overwrite
	if v, ok := s.Get("k"); !ok || v != "v2" {
		t.Fatalf("got %q, %v; want v2", v, ok)
	}
}

func TestExpiry(t *testing.T) {
	s, clock := newTestStore()
	s.Set("k", "v", 100*time.Millisecond, false)

	*clock = clock.Add(99 * time.Millisecond)
	if _, ok := s.Get("k"); !ok {
		t.Fatal("key expired early")
	}
	*clock = clock.Add(1 * time.Millisecond)
	if _, ok := s.Get("k"); ok {
		t.Fatal("key still readable at its deadline")
	}
	if len(s.data) != 0 {
		t.Fatal("lazy expiry should have deleted the key from the map")
	}
}

func TestSetWithoutTTLClearsOldTTL(t *testing.T) {
	s, clock := newTestStore()
	s.Set("k", "v", time.Second, false)
	s.Set("k", "v", 0, false)
	*clock = clock.Add(time.Hour)
	if _, ok := s.Get("k"); !ok {
		t.Fatal("plain SET should have removed the expiry")
	}
}

func TestTTL(t *testing.T) {
	s, clock := newTestStore()
	s.Set("forever", "v", 0, false)
	s.Set("short", "v", 10*time.Second, false)
	*clock = clock.Add(4 * time.Second)

	if _, code := s.TTL("missing"); code != -2 {
		t.Errorf("missing key: got %d, want -2", code)
	}
	if _, code := s.TTL("forever"); code != -1 {
		t.Errorf("no-expiry key: got %d, want -1", code)
	}
	if left, code := s.TTL("short"); code != 0 || left != 6*time.Second {
		t.Errorf("got %v (code %d), want 6s", left, code)
	}
}

func TestSetNX(t *testing.T) {
	s, clock := newTestStore()
	if !s.Set("lock", "a", time.Second, true) {
		t.Fatal("NX on a missing key should succeed")
	}
	if s.Set("lock", "b", 0, true) {
		t.Fatal("NX on an existing key should fail")
	}
	*clock = clock.Add(time.Second)
	if !s.Set("lock", "c", 0, true) {
		t.Fatal("NX should succeed once the old key has expired")
	}
}

func TestDeleteAndExists(t *testing.T) {
	s, clock := newTestStore()
	s.Set("a", "1", 0, false)
	s.Set("b", "1", 0, false)
	s.Set("gone", "1", time.Millisecond, false)
	*clock = clock.Add(time.Second)

	if n := s.Exists("a", "a", "b", "gone", "nope"); n != 3 {
		t.Errorf("Exists: got %d, want 3 (a counts twice, expired key doesn't count)", n)
	}
	if n := s.Delete("a", "gone", "nope"); n != 1 {
		t.Errorf("Delete: got %d, want 1", n)
	}
}

func TestDeleteExpired(t *testing.T) {
	s, clock := newTestStore()
	s.Set("keep", "v", 0, false)
	s.Set("x", "v", time.Second, false)
	s.Set("y", "v", time.Second, false)
	*clock = clock.Add(2 * time.Second)

	// Nobody reads x or y, so only the active sweep can free them.
	if n := s.DeleteExpired(); n != 2 {
		t.Fatalf("removed %d keys, want 2", n)
	}
	if len(s.data) != 1 {
		t.Fatalf("map has %d keys, want 1", len(s.data))
	}
}

// Hammer the store from 100 goroutines at once. Run with `go test -race`:
// delete the lock calls from store.go and the race detector fails this test.
func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := 0; g < 100; g++ {
		wg.Go(func() {
			for i := 0; i < 500; i++ {
				k := "k" + strconv.Itoa(i%20)
				s.Set(k, strconv.Itoa(g), time.Duration(i%3)*time.Millisecond, false)
				s.Get(k)
				s.Exists(k)
				if i%10 == 0 {
					s.Delete(k)
					s.DeleteExpired()
				}
			}
		})
	}
	wg.Wait()
}

// 100 clients race to grab the same lock with SET NX. Exactly one may win.
// This is the check-then-act race that doing the check inside the lock prevents.
func TestSetNXHasExactlyOneWinner(t *testing.T) {
	s := New()
	var winners atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 100; g++ {
		wg.Go(func() {
			if s.Set("lock", strconv.Itoa(g), 0, true) {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	if n := winners.Load(); n != 1 {
		t.Fatalf("%d goroutines acquired the lock, want exactly 1", n)
	}
}

func TestSnapshotAndFlush(t *testing.T) {
	s, clock := newTestStore()
	s.Set("plain", "1", 0, false)
	s.Set("ttl", "2", 10*time.Second, false)
	s.Set("dead", "3", time.Second, false)
	*clock = clock.Add(4 * time.Second)

	got := map[string]Item{}
	for _, it := range s.Snapshot() {
		got[it.Key] = it
	}
	if len(got) != 2 {
		t.Fatalf("snapshot has %d keys, want 2 (expired key must be left out)", len(got))
	}
	if it := got["plain"]; it.Value != "1" || it.TTL != 0 {
		t.Errorf("plain: got %+v", it)
	}
	if it := got["ttl"]; it.Value != "2" || it.TTL != 6*time.Second {
		t.Errorf("ttl: got %+v, want 6s left", it)
	}

	s.Flush()
	if n := s.Exists("plain", "ttl"); n != 0 {
		t.Fatalf("%d keys survived Flush", n)
	}
}
