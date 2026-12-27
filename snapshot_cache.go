package dalgo2rtdb

import (
	"container/list"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

// SnapshotCacheConfig bounds reusable JSON and ETags for one database handle.
// All limits must be positive. MaxBytes accounts for retained JSON buffers,
// validators, and path strings. MaxEntries also bounds cache bookkeeping.
type SnapshotCacheConfig struct {
	MaxEntries int
	MaxBytes   int
	TTL        time.Duration

	// IncludePath selects canonical record paths without a leading slash. A
	// nil predicate selects every record path. It must be pure and safe to
	// call concurrently.
	IncludePath func(path string) bool
}

type snapshot struct {
	raw  json.RawMessage
	etag string
}

type snapshotEntry struct {
	snapshot
	path      string
	bytes     int
	expiresAt time.Time
}

type snapshotCache struct {
	cfg SnapshotCacheConfig

	mu      sync.Mutex
	entries map[string]*list.Element
	order   list.List
	bytes   int
}

func newSnapshotCache(cfg *SnapshotCacheConfig) (*snapshotCache, error) {
	if cfg == nil {
		return nil, nil
	}
	if cfg.MaxEntries <= 0 || cfg.MaxBytes <= 0 || cfg.TTL <= 0 {
		return nil, fmt.Errorf("%w: snapshot cache limits must be positive", ErrInvalidConfig)
	}
	return &snapshotCache{cfg: *cfg, entries: make(map[string]*list.Element)}, nil
}

func (c *snapshotCache) includes(path string) bool {
	return c != nil && (c.cfg.IncludePath == nil || c.cfg.IncludePath(path))
}

func (c *snapshotCache) get(path string) (snapshot, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem := c.entries[path]
	if elem == nil {
		return snapshot{}, false
	}
	entry := elem.Value.(snapshotEntry)
	if !time.Now().Before(entry.expiresAt) {
		c.remove(elem)
		return snapshot{}, false
	}
	c.order.MoveToFront(elem)
	return entry.snapshot, true
}

func (c *snapshotCache) put(path string, value snapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.entries[path]; old != nil {
		c.remove(old)
	}
	size := len(path) + len(value.etag) + cap(value.raw)
	if size > c.cfg.MaxBytes {
		return
	}
	for len(c.entries) >= c.cfg.MaxEntries || c.bytes > c.cfg.MaxBytes-size {
		c.remove(c.order.Back())
	}
	// The SDK unmarshals into an owned JSON buffer. Keep it immutable. Clone
	// the strings to avoid retaining larger backing strings from the wire.
	entry := snapshotEntry{snapshot: value, path: strings.Clone(path), bytes: size, expiresAt: time.Now().Add(c.cfg.TTL)}
	entry.etag = strings.Clone(entry.etag)
	c.entries[entry.path] = c.order.PushFront(entry)
	c.bytes += size
}

func (c *snapshotCache) remove(elem *list.Element) {
	entry := elem.Value.(snapshotEntry)
	delete(c.entries, entry.path)
	c.order.Remove(elem)
	c.bytes -= entry.bytes
}
