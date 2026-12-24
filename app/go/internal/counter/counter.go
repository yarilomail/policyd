// Package counter keeps the counters of policyd in Redis: one key for each
// direction, mailbox and clock hour. Redis only stores the numbers. policyd
// takes the hour from its own clock, names the key, compares with the limit
// and sets the lifetime.
package counter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Result is the answer of one check.
type Result struct {
	// Allowed is false when the request goes over the limit.
	Allowed bool
	// Used is the count of this hour that the call saw.
	Used int64
	// FirstRefusal is true for the first refusal of this mailbox in this hour
	// in the whole installation: only that one is logged at INFO.
	FirstRefusal bool
	// HourEnd is when the count of this hour stops applying.
	HourEnd time.Time
}

// Clock is the clock of policyd.
type Clock func() time.Time

// Counter is the counters of one direction ("send" or "receive").
type Counter struct {
	rdb       redis.UniversalClient
	prefix    string
	direction string
	opTimeout time.Duration
	now       Clock
}

// New makes a Counter. prefix is key_prefix; opTimeout is redis_op_timeout
// and bounds each call.
func New(rdb redis.UniversalClient, prefix, direction string, opTimeout time.Duration) *Counter {
	return &Counter{rdb: rdb, prefix: prefix, direction: direction, opTimeout: opTimeout, now: time.Now}
}

// WithClock replaces the clock; for tests.
func (c *Counter) WithClock(now Clock) *Counter {
	c.now = now
	return c
}

// hour is the key names and the end of the clock hour of t.
type hour struct {
	count, logged string
	end           time.Time
}

func (c *Counter) hourOf(mailbox string, t time.Time) hour {
	t = t.UTC()
	h := t.Format("2006010215")
	return hour{
		count:  c.prefix + c.direction + ":" + mailbox + ":" + h,
		logged: c.prefix + "logged:" + c.direction + ":" + mailbox + ":" + h,
		end:    t.Truncate(time.Hour).Add(time.Hour),
	}
}

// ttl is the time from t to the end of its hour, at least one millisecond:
// the smallest lifetime SET PX takes, a protocol fact and not a setting. The
// lifetime is relative, so a Redis clock that runs ahead of this pod cannot
// make a key expire before it is written.
func ttl(t, end time.Time) time.Duration {
	if d := end.Sub(t); d >= time.Millisecond {
		return d
	}
	return time.Millisecond
}

// Check reads the count of this hour (GET) and refuses when it already
// reached limit. It writes nothing but the "refusal logged" flag.
func (c *Counter) Check(ctx context.Context, mailbox string, limit int64) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	t := c.now()
	h := c.hourOf(mailbox, t)
	used, err := c.rdb.Get(ctx, h.count).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return Result{}, fmt.Errorf("counter: get: %w", err)
	}
	res := Result{Allowed: used < limit, Used: used, HourEnd: h.end}
	if !res.Allowed {
		if res.FirstRefusal, err = c.markRefusal(ctx, h, t); err != nil {
			return Result{}, err
		}
	}
	return res, nil
}

// Add adds delta, compares the new count with limit, and takes delta back
// when the count went over it.
//
// The key is created with its lifetime before it is increased: SET key 0 NX
// PX <to the end of the hour>, then INCRBY, in one pipeline. INCRBY and
// DECRBY keep the lifetime. A pod that stops between the two commands leaves
// a key that holds 0 and still expires; no key is ever left without one.
func (c *Counter) Add(ctx context.Context, mailbox string, delta, limit int64) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	t := c.now()
	h := c.hourOf(mailbox, t)
	var incr *redis.IntCmd
	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.SetArgs(ctx, h.count, 0, redis.SetArgs{Mode: "NX", TTL: ttl(t, h.end)})
		incr = p.IncrBy(ctx, h.count, delta)
		return nil
	})
	// SET NX answers nil when the key is already there; only INCRBY counts.
	if err != nil && !errors.Is(err, redis.Nil) {
		return Result{}, fmt.Errorf("counter: incrby: %w", err)
	}
	used, err := incr.Result()
	if err != nil {
		return Result{}, fmt.Errorf("counter: incrby: %w", err)
	}
	if used <= limit {
		return Result{Allowed: true, Used: used, HourEnd: h.end}, nil
	}
	// Over the limit: take delta back. The key may have expired since: SET NX
	// gives it a lifetime again before DECRBY touches it. When this hour has
	// already ended by this pod's clock, nobody reads the key again.
	now := c.now()
	if now.Before(h.end) {
		if _, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			p.SetArgs(ctx, h.count, 0, redis.SetArgs{Mode: "NX", TTL: ttl(now, h.end)})
			p.DecrBy(ctx, h.count, delta)
			return nil
		}); err != nil && !errors.Is(err, redis.Nil) {
			return Result{}, fmt.Errorf("counter: decrby: %w", err)
		}
	}
	res := Result{Allowed: false, Used: used - delta, HourEnd: h.end}
	if res.FirstRefusal, err = c.markRefusal(ctx, h, now); err != nil {
		return Result{}, err
	}
	return res, nil
}

// markRefusal sets the "refusal logged" flag of the hour with SET NX and
// reports whether this call set it.
func (c *Counter) markRefusal(ctx context.Context, h hour, t time.Time) (bool, error) {
	ok, err := c.rdb.SetNX(ctx, h.logged, 1, ttl(t, h.end)).Result()
	if err != nil {
		return false, fmt.Errorf("counter: set nx: %w", err)
	}
	return ok, nil
}

// Usage is the count of mailbox in the current clock hour, for the admin
// port: it reads and changes nothing else.
type Usage struct {
	Key     string // the Redis key of the hour
	Used    int64
	HourEnd time.Time
}

// Peek reads the count of the current hour.
func (c *Counter) Peek(ctx context.Context, mailbox string) (Usage, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	h := c.hourOf(mailbox, c.now())
	used, err := c.rdb.Get(ctx, h.count).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return Usage{}, fmt.Errorf("counter: get: %w", err)
	}
	return Usage{Key: h.count, Used: used, HourEnd: h.end}, nil
}

// Reset deletes the count of the current hour, only that key, and reports
// whether there was one.
func (c *Counter) Reset(ctx context.Context, mailbox string) (Usage, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	h := c.hourOf(mailbox, c.now())
	n, err := c.rdb.Del(ctx, h.count).Result()
	if err != nil {
		return Usage{}, false, fmt.Errorf("counter: del: %w", err)
	}
	return Usage{Key: h.count, HourEnd: h.end}, n == 1, nil
}
