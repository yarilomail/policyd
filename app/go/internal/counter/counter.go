// Package counter keeps the counters of policyd in Redis: one key for each
// direction and mailbox. The first message of a mailbox makes the key with
// the lifetime of one window; the next messages only increase it. When the
// key expires, the window ends and the next message opens a new one. Redis
// only stores the numbers and the lifetime. policyd names the key, compares
// with the limit and sets the lifetime.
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
	// Used is the count of the current window that the call saw.
	Used int64
	// FirstRefusal is true for the first refusal of this mailbox in this
	// window in the whole installation: only that one is logged at INFO.
	FirstRefusal bool
	// WindowEnd is when the count of the current window stops applying: now
	// plus the remaining lifetime of the key. Zero when there is no key.
	WindowEnd time.Time
}

// Clock is the clock of policyd.
type Clock func() time.Time

// Counter is the counters of one direction ("send" or "receive").
type Counter struct {
	rdb       redis.UniversalClient
	prefix    string
	direction string
	window    time.Duration
	opTimeout time.Duration
	now       Clock
}

// New makes a Counter. prefix is key_prefix; window is the length of the
// window, above 0 (the configuration checks it); opTimeout
// is redis_op_timeout and bounds each call.
func New(rdb redis.UniversalClient, prefix, direction string, window, opTimeout time.Duration) *Counter {
	return &Counter{rdb: rdb, prefix: prefix, direction: direction, window: window, opTimeout: opTimeout, now: time.Now}
}

// WithClock replaces the clock; for tests. The clock only turns the
// remaining lifetime into a time: the window itself is the lifetime of the
// key in Redis.
func (c *Counter) WithClock(now Clock) *Counter {
	c.now = now
	return c
}

// keys is the key names of one mailbox.
type keys struct{ count, logged string }

func (c *Counter) keysOf(mailbox string) keys {
	return keys{
		count:  c.prefix + c.direction + ":" + mailbox,
		logged: c.prefix + "logged:" + c.direction + ":" + mailbox,
	}
}

// end turns the PTTL answer into the end of the window: zero when the key
// does not exist (-2), now plus the lifetime otherwise.
func end(now time.Time, pttl time.Duration) time.Time {
	if pttl <= 0 {
		return time.Time{}
	}
	return now.Add(pttl)
}

// noLifetime is the PTTL answer for a key without a lifetime.
const noLifetime = time.Duration(-1)

// add runs SET NX, INCRBY delta and PTTL in one pipeline, and gives the
// key its lifetime again when PTTL says it has none: the key went away
// between SET NX and INCRBY, and INCRBY made a new one without a lifetime.
// The key is never left without one.
func (c *Counter) add(ctx context.Context, key string, delta int64) (int64, time.Duration, error) {
	var incr *redis.IntCmd
	var pttl *redis.DurationCmd
	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.SetArgs(ctx, key, 0, redis.SetArgs{Mode: "NX", TTL: c.window})
		incr = p.IncrBy(ctx, key, delta)
		pttl = p.PTTL(ctx, key)
		return nil
	})
	// SET NX answers nil when the key is already there; only INCRBY counts.
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, 0, err
	}
	used, err := incr.Result()
	if err != nil {
		return 0, 0, err
	}
	d, err := pttl.Result()
	if err != nil {
		return 0, 0, err
	}
	if d == noLifetime {
		if err := c.rdb.PExpire(ctx, key, c.window).Err(); err != nil {
			return 0, 0, err
		}
		d = c.window
	}
	return used, d, nil
}

// takeBack runs DECRBY delta and PTTL in one pipeline. When PTTL says the
// key has no lifetime, the key expired after INCRBY and DECRBY made a new
// one that holds -delta: a lifetime would open a window with more room than
// the limit, so the key is deleted and the next message opens a window
// from zero. It gives the remaining lifetime, 0 when the key is gone.
func (c *Counter) takeBack(ctx context.Context, key string, delta int64) (time.Duration, error) {
	var pttl *redis.DurationCmd
	if _, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.DecrBy(ctx, key, delta)
		pttl = p.PTTL(ctx, key)
		return nil
	}); err != nil {
		return 0, err
	}
	d := pttl.Val()
	if d == noLifetime {
		if err := c.rdb.Del(ctx, key).Err(); err != nil {
			return 0, err
		}
		return 0, nil
	}
	return d, nil
}

// Check reads the count of the current window (GET and PTTL) and refuses
// when it already reached limit. It writes nothing but the "refusal logged"
// flag.
func (c *Counter) Check(ctx context.Context, mailbox string, limit int64) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	k := c.keysOf(mailbox)
	used, d, err := c.read(ctx, k.count)
	if err != nil {
		return Result{}, err
	}
	res := Result{Allowed: used < limit, Used: used, WindowEnd: end(c.now(), d)}
	if !res.Allowed {
		if res.FirstRefusal, err = c.markRefusal(ctx, k, d); err != nil {
			return Result{}, err
		}
	}
	return res, nil
}

// read is GET and PTTL of key in one pipeline: the count (0 when there is
// no key) and its remaining lifetime.
func (c *Counter) read(ctx context.Context, key string) (int64, time.Duration, error) {
	var get *redis.StringCmd
	var pttl *redis.DurationCmd
	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		get = p.Get(ctx, key)
		pttl = p.PTTL(ctx, key)
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, 0, fmt.Errorf("counter: get: %w", err)
	}
	used, err := get.Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, 0, fmt.Errorf("counter: get: %w", err)
	}
	d, err := pttl.Result()
	if err != nil {
		return 0, 0, fmt.Errorf("counter: pttl: %w", err)
	}
	return used, d, nil
}

// Add adds delta, compares the new count with limit, and takes delta back
// when the count went over it.
//
// The key is created with its lifetime before it is increased: SET key 0 NX
// PX <window>, then INCRBY and PTTL, in one pipeline. INCRBY and DECRBY keep
// the lifetime. A pod that stops between SET NX and INCRBY leaves a key that
// holds 0 and still expires.
func (c *Counter) Add(ctx context.Context, mailbox string, delta, limit int64) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	k := c.keysOf(mailbox)
	used, d, err := c.add(ctx, k.count, delta)
	if err != nil {
		return Result{}, fmt.Errorf("counter: incrby: %w", err)
	}
	if used <= limit {
		return Result{Allowed: true, Used: used, WindowEnd: end(c.now(), d)}, nil
	}
	// Over the limit: take delta back. When the key expired in between,
	// takeBack deletes the key that DECRBY made.
	if d, err = c.takeBack(ctx, k.count, delta); err != nil {
		return Result{}, fmt.Errorf("counter: decrby: %w", err)
	}
	res := Result{Allowed: false, Used: used - delta, WindowEnd: end(c.now(), d)}
	if res.FirstRefusal, err = c.markRefusal(ctx, k, d); err != nil {
		return Result{}, err
	}
	return res, nil
}

// markRefusal sets the "refusal logged" flag of the window with SET NX, for
// the remaining lifetime d of the count, and reports whether this call set
// it.
func (c *Counter) markRefusal(ctx context.Context, k keys, d time.Duration) (bool, error) {
	if d <= 0 {
		d = c.window
	}
	ok, err := c.rdb.SetNX(ctx, k.logged, 1, d).Result()
	if err != nil {
		return false, fmt.Errorf("counter: set nx: %w", err)
	}
	return ok, nil
}

// Usage is the count of mailbox in the current window, for the admin port:
// it reads and changes nothing else.
type Usage struct {
	Key  string // the Redis key of the count
	Used int64
	// WindowEnd is now plus the remaining lifetime of the key; zero when
	// there is no key, that is no window is open.
	WindowEnd time.Time
}

// Peek reads the count of the current window.
func (c *Counter) Peek(ctx context.Context, mailbox string) (Usage, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	k := c.keysOf(mailbox)
	used, d, err := c.read(ctx, k.count)
	if err != nil {
		return Usage{}, err
	}
	return Usage{Key: k.count, Used: used, WindowEnd: end(c.now(), d)}, nil
}

// Reset deletes the count of the current window and the flag of its first
// refusal, in one DEL, and reports whether there was a count. The next
// message opens a new window, and its first refusal logs at INFO again.
func (c *Counter) Reset(ctx context.Context, mailbox string) (Usage, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	k := c.keysOf(mailbox)
	var exists *redis.IntCmd
	if _, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		exists = p.Exists(ctx, k.count)
		p.Del(ctx, k.count, k.logged)
		return nil
	}); err != nil {
		return Usage{}, false, fmt.Errorf("counter: del: %w", err)
	}
	return Usage{Key: k.count}, exists.Val() == 1, nil
}
