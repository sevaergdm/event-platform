package cache

import (
	"sync"
	"time"
)

type EventCache struct {
	mu        sync.RWMutex
	seen      map[string]time.Time
	retention time.Duration
}

func NewCache(retention time.Duration) EventCache {
	return EventCache{
		seen:      make(map[string]time.Time),
		retention: retention,
	}
}

func (c *EventCache) CheckAndMarkSeen(id string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	seenAt, exists := c.seen[id]
	if exists && time.Since(seenAt) <= c.retention {
		return true
	}

	c.seen[id] = time.Now()
	return false
}

func (c *EventCache) Add(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.seen[id] = time.Now()
}

func (c *EventCache) RemoveExpired() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	cutoff := time.Now().Add(-c.retention)
	removed := 0

	for id, inserted := range c.seen {
		if inserted.Before(cutoff) {
			delete(c.seen, id)
			removed++
		}
	}
	return removed
}
