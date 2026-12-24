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
	// Err is the query error; the global limit applies.
	Err error
	// Cached is true when the answer came from the cache.
	Cached bool
}

// Resolver gives the limit of a mailbox: the cascade over the row of the
// database, the global limit when the database has none or fails.
type Resolver struct {
	src    Source // nil: no database, the global limit always
	global int64
	ttl    time.Duration
	now    func() time.Time

	mu        sync.Mutex
	cache     map[string]entry
	nextSweep time.Time
}

type entry struct {
	row     Row
	err     error
	expires time.Time
}

// NewResolver gives the sending limit from src with global as the last
// level. ttl is sql_cache_ttl: each address costs at most one query in ttl;
// 0 turns the cache off. A failed query is kept as long as an answer, so a
// database outage costs one query for each address in ttl, not one for each
// request.
func NewResolver(src Source, global int64, ttl time.Duration) *Resolver {
	return &Resolver{src: src, global: global, ttl: ttl, now: time.Now, cache: map[string]entry{}}
}

// Send returns the sending limit of mailbox.
func (r *Resolver) Send(ctx context.Context, mailbox string) Decision {
	if r.src == nil {
		return Decision{Enabled: true, Limit: r.global, Level: LevelGlobal}
	}
	row, err, cached := r.lookup(ctx, mailbox)
	if err != nil {
		return Decision{Enabled: true, Limit: r.global, Level: LevelGlobal, Err: err, Cached: cached}
	}
	d := Decision{Enabled: !row.Enabled.Set || row.Enabled.N != 0, Cached: cached}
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

func (r *Resolver) lookup(ctx context.Context, addr string) (Row, error, bool) {
	if r.ttl <= 0 {
		row, err := r.src.Lookup(ctx, addr)
		return row, err, false
	}
	t := r.now()
	r.mu.Lock()
	if e, ok := r.cache[addr]; ok && t.Before(e.expires) {
		r.mu.Unlock()
		return e.row, e.err, true
	}
	r.mu.Unlock()

	row, err := r.src.Lookup(ctx, addr)

	t = r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	// Expired entries go once in each ttl, so the cache holds at most the
	// addresses of the last two ttl.
	if !t.Before(r.nextSweep) {
		for k, e := range r.cache {
			if !t.Before(e.expires) {
				delete(r.cache, k)
			}
		}
		r.nextSweep = t.Add(r.ttl)
	}
	r.cache[addr] = entry{row: row, err: err, expires: t.Add(r.ttl)}
	return row, err, false
}
