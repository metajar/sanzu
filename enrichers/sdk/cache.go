package sdk

// The lookup cache (lookup-only enrichers, and lookup_unlisted): sharded, byte
// bounded with sampled-LRU eviction, and SDK-owned single-flight.

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	stFound uint8 = iota
	stNotFound
	stAmbiguous
	stError
)

// centry is immutable apart from its atomics.
type centry struct {
	vals       []any
	fetched    int64
	size       int64
	state      uint8
	retryAt    atomic.Int64 // no new call for this key before
	used       atomic.Int64
	refreshing atomic.Bool
}

// flight is one in-progress fetch. res and why are set before done is closed.
type flight struct {
	done chan struct{}
	res  *centry // nil: no result (see why)
	why  reason
}

func finished(res *centry, why reason) *flight {
	f := &flight{done: make(chan struct{}), res: res, why: why}
	close(f.done)
	return f
}

func (f *flight) isDone() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

type shard[K comparable] struct {
	mu      sync.RWMutex
	m       map[K]*centry
	flights map[K]*flight
}

const nShards = 16

type cache[K comparable] struct {
	seed   maphash.Seed
	shards [nShards]shard[K]
	bytes  atomic.Int64
	n      atomic.Int64
	max    atomic.Int64
}

func newCache[K comparable](max int64) *cache[K] {
	c := &cache[K]{seed: maphash.MakeSeed()}
	for i := range c.shards {
		c.shards[i].m = map[K]*centry{}
		c.shards[i].flights = map[K]*flight{}
	}
	c.max.Store(max)
	return c
}

func (c *cache[K]) index(k K) int { return int(maphash.Comparable(c.seed, k) % nShards) }

func (c *cache[K]) get(k K) *centry {
	s := &c.shards[c.index(k)]
	s.mu.RLock()
	e := s.m[k]
	s.mu.RUnlock()
	return e
}

// put stores e and evicts until the cache is within its byte bound.
func (c *cache[K]) put(k K, keys []keyField, e *centry) {
	var zero K
	e.size += mapSlot(unsafe.Sizeof(zero)+8) + int64(unsafe.Sizeof(centry{})) + keyBytes(unsafe.Pointer(&k), keys)
	i := c.index(k)
	s := &c.shards[i]
	s.mu.Lock()
	if old := s.m[k]; old != nil {
		c.bytes.Add(-old.size)
		c.n.Add(-1)
	}
	s.m[k] = e
	c.bytes.Add(e.size)
	c.n.Add(1)
	s.mu.Unlock()
	c.evict(i)
}

const evictSample = 8

// evict drops the least recently used of a random sample, shard by shard, until
// the cache is within bounds.
func (c *cache[K]) evict(from int) {
	empty := 0
	for i := from; c.bytes.Load() > c.max.Load() && empty < nShards; i = (i + 1) % nShards {
		s := &c.shards[i]
		s.mu.Lock()
		var victim K
		var ve *centry
		n := 0
		for k, e := range s.m { // map iteration order is random
			if ve == nil || e.used.Load() < ve.used.Load() {
				victim, ve = k, e
			}
			if n++; n == evictSample {
				break
			}
		}
		if ve != nil {
			delete(s.m, victim)
			c.bytes.Add(-ve.size)
			c.n.Add(-1)
			empty = 0
		} else {
			empty++
		}
		s.mu.Unlock()
	}
}
