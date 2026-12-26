package limits

import (
	"context"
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
	// Blocked is true when the mailbox may not send at all
	// (policyd_send_blocked); it wins over Enabled. Send only.
	Blocked bool
	Limit   int64 // 0 is no limit
	Level   string
	// Err is the error of the query. With a known answer of the address the
	// decision still comes from it; without one the global limit applies.
	Err error
	// Cached is true when this request made no query: the answer came from
	// the cache or from the query of another request for the same address.
	Cached bool
	// Mailbox and Domain are the two levels of the database (not set: NULL,
	// no row, or no answer); Global is the limit of the configuration.
	Mailbox, Domain Value
	Global          int64
}

// Resolver gives the limits of a mailbox: the cascade over the row of the
// database, the global limit when the database has no answer for it.
type Resolver struct {
	src          Source // nil: no database, the global limits always
	sendLimit    int64
	receiveLimit int64
	c            *cache[Row]
}

// NewResolver gives the limits from src with send and receive as the global
// level. ttl is sql_cache_ttl: each address costs at most one query in ttl;
// 0 turns the cache off.
//
// A sending mailbox is a SASL login, so the answers of the senders are
// pinned: the cache holds one entry for each mailbox that sent mail since
// the start of the process (owner, 2026-12-24). A recipient is pinned only
// when the database has its mailbox row (policyd_enabled is not NULL); any
// other recipient answer goes one ttl after it expired.
func NewResolver(src Source, send, receive int64, ttl time.Duration) *Resolver {
	return &Resolver{src: src, sendLimit: send, receiveLimit: receive, c: newCache[Row](ttl)}
}

var (
	pinAlways     = func(Row) bool { return true }
	pinMailboxRow = func(r Row) bool { return r.Enabled.Set }
)

// Send returns the sending limit of mailbox.
func (r *Resolver) Send(ctx context.Context, mailbox string) Decision {
	return r.decide(ctx, mailbox, r.sendLimit, pinAlways, func(row Row) (Value, Value) { return row.SendMailbox, row.SendDomain },
		func(row Row) bool { return row.SendBlocked.Set && row.SendBlocked.N != 0 })
}

// Receive returns the receiving limit of mailbox.
func (r *Resolver) Receive(ctx context.Context, mailbox string) Decision {
	return r.decide(ctx, mailbox, r.receiveLimit, pinMailboxRow, func(row Row) (Value, Value) { return row.ReceiveMailbox, row.ReceiveDomain }, nil)
}

func (r *Resolver) decide(ctx context.Context, mailbox string, global int64, pin func(Row) bool, levels func(Row) (Value, Value), blocked func(Row) bool) Decision {
	if r.src == nil {
		return Decision{Enabled: true, Limit: global, Level: LevelGlobal, Global: global}
	}
	e, err, cached := r.c.get(ctx, mailbox, func(ctx context.Context) (Row, error) { return r.src.Lookup(ctx, mailbox) }, policy[Row]{pin: pin})
	if !e.good {
		return Decision{Enabled: true, Limit: global, Level: LevelGlobal, Err: err, Cached: cached, Global: global}
	}
	row := e.v
	mb, dom := levels(row)
	d := Decision{Enabled: !row.Enabled.Set || row.Enabled.N != 0, Err: err, Cached: cached, Mailbox: mb, Domain: dom, Global: global}
	d.Blocked = blocked != nil && blocked(row)
	switch {
	case mb.Set:
		d.Limit, d.Level = mb.N, LevelMailbox
	case dom.Set:
		d.Limit, d.Level = dom.N, LevelDomain
	default:
		d.Limit, d.Level = global, LevelGlobal
	}
	return d
}
