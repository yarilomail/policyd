package limits

import (
	"context"
	"sync"
	"time"
)

// Levels, the "level" label of yarilo_policyd_refusals_total.
const (
	LevelMailbox = "mailbox"
	LevelDomain  = "domain"
	LevelGlobal  = "global"
)

// Source is the part of SQL the resolver uses.
type Source interface {
	Lookup(ctx context.Context, addr string) (Row, error)
}

// Decision is the sending limit of one mailbox.
type Decision struct {
	// Enabled is false when the mailbox is outside the limits
	// (limits_enabled = 0).
	Enabled bool
	Limit   int64 // 0 is no limit
	Level   string
	// Err is the error of the query. With a known answer of the address the
	// decision still comes from it; without one the global limit applies.
	Err error
	// Cached is true when this request made no query: the answer came from
	// the cache or from the query of another request for the same address.
	Cached bool
}

// Resolver gives the limit of a mailbox: the cascade over the row of the
// database, the global limit when the database has no answer for it.
type Resolver struct {
	src    Source // nil: no database, the global limit always
	global int64
	ttl    time.Duration
	now    func() time.Time

	mu        sync.Mutex
	cache     map[string]entry
	inflight  map[string]*flight
	nextSweep time.Time
}

// entry is what the cache keeps for one address until expires.
type entry struct {
	row  Row
	good bool // row is an answer of the database
	// kept: the last refresh failed and row is the earlier answer, kept in
	// use until a refresh succeeds.
	kept    bool
	err     error
	expires time.Time
}

// flight is the one query running for an address; the other requests for it
// wait for its result.
type flight struct {
	done chan struct{}
	e    entry
}

// NewResolver gives the sending limit from src with global as the last
// level. ttl is sql_cache_ttl: each address costs at most one query in ttl;
// 0 turns the cache off. Only one query for an address runs at a time. A
// failed refresh does not replace a good answer: the answer stays in use and
// the next try for the address comes after ttl. An address without a good
// answer gets the global limit, and its next try also comes after ttl.
func NewResolver(src Source, global int64, ttl time.Duration) *Resolver {
	return &Resolver{src: src, global: global, ttl: ttl, now: time.Now,
		cache: map[string]entry{}, inflight: map[string]*flight{}}
}

// Send returns the sending limit of mailbox.
func (r *Resolver) Send(ctx context.Context, mailbox string) Decision {
	if r.src == nil {
		return Decision{Enabled: true, Limit: r.global, Level: LevelGlobal}
	}
	e, err, cached := r.lookup(ctx, mailbox)
	if !e.good {
		return Decision{Enabled: true, Limit: r.global, Level: LevelGlobal, Err: err, Cached: cached}
	}
	row := e.row
	d := Decision{Enabled: !row.Enabled.Set || row.Enabled.N != 0, Err: err, Cached: cached}
	switch {
	case row.SendMailbox.Set:
		d.Limit, d.Level = row.SendMailbox.N, LevelMailbox
	case row.SendDomain.Set:
		d.Limit, d.Level = row.SendDomain.N, LevelDomain
	default:
		d.Limit, d.Level = r.global, LevelGlobal
	}
	return d
}

// lookup returns the entry of addr, the error of the query this request made
// or waited for, and whether this request made no query of its own.
func (r *Resolver) lookup(ctx context.Context, addr string) (entry, error, bool) {
	if r.ttl <= 0 {
		row, err := r.src.Lookup(ctx, addr)
		return entry{row: row, good: err == nil, err: err}, err, false
	}
	r.mu.Lock()
	old, have := r.cache[addr]
	if have && r.now().Before(old.expires) {
		r.mu.Unlock()
		return old, nil, true
	}
	if f, ok := r.inflight[addr]; ok {
		r.mu.Unlock()
		// The query of f ends within sql_timeout; a request that cannot wait
		// so long takes what the cache had.
		select {
		case <-f.done:
			return f.e, nil, true
		case <-ctx.Done():
			if have && old.good {
				return old, ctx.Err(), true
			}
			return entry{}, ctx.Err(), true
		}
	}
	f := &flight{done: make(chan struct{})}
	r.inflight[addr] = f
	r.mu.Unlock()

	// The query serves every request that waits for it, so the end of this
	// request does not cancel it; sql_timeout bounds it.
	row, err := r.src.Lookup(context.WithoutCancel(ctx), addr)

	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.now()
	old, have = r.cache[addr]
	var e entry
	switch {
	case err == nil:
		e = entry{row: row, good: true}
	case have && old.good:
		e = entry{row: old.row, good: true, kept: true, err: err}
	default:
		e = entry{err: err}
	}
	e.expires = t.Add(r.ttl)
	r.sweep(t)
	r.cache[addr] = e
	f.e = e
	delete(r.inflight, addr)
	close(f.done)
	return e, err, false
}

// sweep runs once in each ttl. It removes an entry one ttl after it
// expired, so an expired answer is still there to keep when its refresh
// fails; the cache then holds the addresses of the last three ttl. An entry
// whose answer is kept through a failed refresh is never removed: it goes
// only after a refresh succeeds and it expires unused.
func (r *Resolver) sweep(t time.Time) {
	if t.Before(r.nextSweep) {
		return
	}
	for k, e := range r.cache {
		if !e.kept && !t.Before(e.expires.Add(r.ttl)) {
			delete(r.cache, k)
		}
	}
	r.nextSweep = t.Add(r.ttl)
}
