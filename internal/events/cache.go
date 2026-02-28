package events

import (
	"sync"
	"time"
)

// EventCache is a thread-safe TTL cache that prevents the same category of
// issue for the same resource from being emitted more than once within a
// configurable time window. Entries are keyed by a fingerprint derived from
// the event's involved object and reason.
type EventCache struct {
	mu        sync.Mutex
	entries   map[string]time.Time
	ttl       time.Duration
	lastSweep time.Time
}

// NewEventCache creates a cache with the given deduplication window.
func NewEventCache(ttl time.Duration) *EventCache {
	return &EventCache{
		entries: make(map[string]time.Time),
		ttl:     ttl,
	}
}

// SeenOrRecord atomically checks whether the fingerprint was already recorded
// within the TTL window. If unseen (or expired) it records the fingerprint and
// returns false. If already present and not expired it returns true.
func (c *EventCache) SeenOrRecord(fingerprint string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	if exp, ok := c.entries[fingerprint]; ok && now.Before(exp) {
		return true
	}
	c.entries[fingerprint] = now.Add(c.ttl)
	return false
}

// Sweep removes all expired entries. It self-throttles to run at most once
// per ttl/2, so callers can invoke it on every reconcile without concern
// for lock contention on large maps.
func (c *EventCache) Sweep() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	if now.Sub(c.lastSweep) < c.ttl/2 {
		return
	}
	c.lastSweep = now

	for k, exp := range c.entries {
		if now.After(exp) {
			delete(c.entries, k)
		}
	}
}

// Len returns the number of entries currently held (including expired ones
// that have not yet been swept).
func (c *EventCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
