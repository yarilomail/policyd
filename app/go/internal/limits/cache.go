package limits

import (
	"context"
	"sync"
	"time"
)

// cache keeps the answers of one query, keyed by address, for ttl.
//
//   - Only one query for a key runs at a time; the other requests for it wait
//     for its result. A request that cannot wait takes what the cache had.
//   - A failed refresh does not replace a good answer (owner, 2026-12-24):
//     the answer stays in use until a refresh succeeds, and the next try for
//     the key comes after ttl. A key without a good answer also gets its next
//     try after ttl.
//   - The sweep, once in each ttl, removes an expired entry without a good
//     answer, and a good answer that is not pinned one ttl after it expired.
//     A pinned good answer is never removed by time.
//
// ttl 0 turns the cache off: each request makes its own query.
type cache[T any] struct {
	ttl time.Duration
	now func() time.Time

	mu        sync.Mutex
	m         map[string]centry[T]
	inflight  map[string]*cflight[T]
	nextSweep time.Time
}

type centry[T any] struct {
	v       T
	good    bool // v is an answer of the database
	pinned  bool // a good answer the sweep never removes
	err     error
	expires time.Time
}

type cflight[T any] struct {
	done chan struct{}
	e    centry[T]
}

func newCache[T any](ttl time.Duration) *cache[T] {
	return &cache[T]{ttl: ttl, now: time.Now, m: map[string]centry[T]{}, inflight: map[string]*cflight[T]{}}
}

// policy says what the cache does with a good answer v of a key.
type policy[T any] struct {
	// keep is false when the answer must not take an entry of its own; it is
	// called outside the lock and may use the cache.
	keep func(v T) bool
	// pin is true when the sweep must never remove the answer.
	pin func(v T) bool
}

// get returns the entry of key, the error of the query this request made or
// waited for, and whether this request made no query of its own.
func (c *cache[T]) get(ctx context.Context, key string, fetch func(context.Context) (T, error), p policy[T]) (centry[T], error, bool) {
	if c.ttl <= 0 {
		v, err := fetch(ctx)
		return centry[T]{v: v, good: err == nil, err: err}, err, false
	}
	c.mu.Lock()
	old, have := c.m[key]
	if have && c.now().Before(old.expires) {
		c.mu.Unlock()
		return old, nil, true
	}
	if f, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		// The query of f ends within sql_timeout; a request that cannot wait
		// so long takes what the cache had.
		select {
		case <-f.done:
			return f.e, nil, true
		case <-ctx.Done():
			if have && old.good {
				return old, ctx.Err(), true
			}
			return centry[T]{}, ctx.Err(), true
		}
	}
	f := &cflight[T]{done: make(chan struct{})}
	c.inflight[key] = f
	c.mu.Unlock()

	// The query serves every request that waits for it, so the end of this
	// request does not cancel it; sql_timeout bounds it.
	v, err := fetch(context.WithoutCancel(ctx))
	keep := err != nil || p.keep == nil || p.keep(v)

	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.now()
	old, have = c.m[key]
	var e centry[T]
	switch {
	case err == nil:
		e = centry[T]{v: v, good: true, pinned: (have && old.pinned) || (p.pin != nil && p.pin(v))}
	case have && old.good:
		e = old
		e.err = err
	default:
		e = centry[T]{err: err}
	}
	e.expires = t.Add(c.ttl)
	c.sweep(t)
	if keep {
		c.m[key] = e
	} else {
		delete(c.m, key)
	}
	f.e = e
	delete(c.inflight, key)
	close(f.done)
	return e, err, false
}

func (c *cache[T]) sweep(t time.Time) {
	if t.Before(c.nextSweep) {
		return
	}
	for k, e := range c.m {
		switch {
		case e.pinned:
		case !e.good && !t.Before(e.expires):
			delete(c.m, k)
		case e.good && !t.Before(e.expires.Add(c.ttl)):
			delete(c.m, k)
		}
	}
	c.nextSweep = t.Add(c.ttl)
}

// size, has and running are for the tests.
func (c *cache[T]) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

func (c *cache[T]) has(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.m[key]
	return ok
}

func (c *cache[T]) running() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.inflight)
}
