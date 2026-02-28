package events

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestEventCache_SeenOrRecord(t *testing.T) {
	c := NewEventCache(100 * time.Millisecond)

	if seen := c.SeenOrRecord("fp-a"); seen {
		t.Fatal("first call should return false (unseen)")
	}
	if seen := c.SeenOrRecord("fp-a"); !seen {
		t.Fatal("second call with same key should return true (seen)")
	}
	if seen := c.SeenOrRecord("fp-b"); seen {
		t.Fatal("different key should return false")
	}
}

func TestEventCache_Expiry(t *testing.T) {
	c := NewEventCache(50 * time.Millisecond)

	c.SeenOrRecord("fp-x")
	if !c.SeenOrRecord("fp-x") {
		t.Fatal("should be seen within TTL")
	}

	time.Sleep(60 * time.Millisecond)

	if c.SeenOrRecord("fp-x") {
		t.Fatal("should be unseen after TTL expires")
	}
}

func TestEventCache_Sweep(t *testing.T) {
	c := NewEventCache(50 * time.Millisecond)

	c.SeenOrRecord("fp-1")
	c.SeenOrRecord("fp-2")
	c.SeenOrRecord("fp-3")

	if c.Len() != 3 {
		t.Fatalf("expected 3 entries, got %d", c.Len())
	}

	time.Sleep(60 * time.Millisecond)
	c.Sweep()

	if c.Len() != 0 {
		t.Fatalf("expected 0 entries after sweep, got %d", c.Len())
	}
}

func TestEventCache_SweepPartial(t *testing.T) {
	c := NewEventCache(100 * time.Millisecond)

	c.SeenOrRecord("fp-old")
	time.Sleep(60 * time.Millisecond)
	c.SeenOrRecord("fp-new")
	c.Sweep()

	if c.Len() != 2 {
		t.Fatalf("expected 2 entries (old not yet expired), got %d", c.Len())
	}

	time.Sleep(50 * time.Millisecond)
	c.Sweep()
	if c.Len() != 1 {
		t.Fatalf("expected 1 entry after old expired, got %d", c.Len())
	}
}

func TestEventCache_ConcurrentAccess(t *testing.T) {
	c := NewEventCache(time.Second)
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			c.SeenOrRecord(fmt.Sprintf("fp-%d", n%10))
		}(i)
	}

	wg.Wait()
	if c.Len() > 10 {
		t.Fatalf("expected at most 10 unique entries, got %d", c.Len())
	}
}
