package server

import (
	"sync"
	"time"
)

// redisGate keeps requests away from a Redis that failed. After a failure
// the gate is open for redis_retry_after: requests in that time do not call
// Redis and get the on_redis_error action at once. When the time is over,
// one request calls Redis again (the probe) while the others still skip it.
// A probe that fails opens the gate again; a call that succeeds closes it.
type redisGate struct {
	retryAfter time.Duration
	now        func() time.Time

	mu      sync.Mutex
	open    bool
	until   time.Time
	probing bool
}

func newRedisGate(retryAfter time.Duration) *redisGate {
	return &redisGate{retryAfter: retryAfter, now: time.Now}
}

// enter tells whether this request calls Redis. probe is true for the one
// request that tries Redis again after redis_retry_after; the caller gives
// it back to done.
func (g *redisGate) enter() (call, probe bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		return true, false
	}
	if g.probing || g.now().Before(g.until) {
		return false, false
	}
	g.probing = true
	return true, true
}

// done records the result of a Redis call that enter let through. aborted
// is a call that the request itself cut (its connection closed or policyd
// stops): it says nothing about Redis. opened is true when this failure
// opened the gate, closed when this success closed it.
func (g *redisGate) done(probe bool, err error, aborted bool) (opened, closed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if probe {
		g.probing = false
	}
	if aborted {
		return false, false
	}
	if err != nil {
		opened = !g.open
		g.open = true
		g.until = g.now().Add(g.retryAfter)
		return opened, false
	}
	closed = g.open
	g.open = false
	return false, closed
}
