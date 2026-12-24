package limits

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// AliasSource is the part of AliasSQL the alias resolver uses.
type AliasSource interface {
	Targets(ctx context.Context, addr string) ([]string, error)
}

// AliasSQL runs alias_sql_query: each row has one column, a list of
// addresses separated by commas.
type AliasSQL struct {
	s *SQL
}

// NewAliasSQL runs q on the pool of s with the timeout of s.
func NewAliasSQL(s *SQL, q Query) *AliasSQL {
	return &AliasSQL{s: &SQL{db: s.db, query: q, timeout: s.timeout}}
}

// Targets returns the addresses addr goes to, in lower case, each once, in
// order. No row gives none.
func (a *AliasSQL) Targets(ctx context.Context, addr string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, a.s.timeout)
	defer cancel()
	rows, err := a.s.db.QueryContext(ctx, a.s.query.text, a.s.query.args(addr)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var gotoList string
		if err := rows.Scan(&gotoList); err != nil {
			return nil, fmt.Errorf("alias_sql_query: %w", err)
		}
		for _, t := range strings.Split(gotoList, ",") {
			t = strings.ToLower(strings.TrimSpace(t))
			if t != "" && !slices.Contains(out, t) {
				out = append(out, t)
			}
		}
	}
	return out, rows.Err()
}

// Errors of the alias resolution. Both give the global limit on the address
// of the recipient.
var (
	ErrAliasLoop = errors.New("alias loop")
	ErrAliasHops = errors.New("too many alias hops")
)

// Target is where a recipient counts.
type Target struct {
	// Key is the mailbox, or the address of the recipient when it goes to
	// several mailboxes.
	Key string
	// Several is true when the recipient goes to more than one mailbox: it
	// counts on its own address with the global limit.
	Several bool
}

// Aliases resolves a recipient through the alias table, in the order of the
// relay that accepts the mail: the row of the address, else the @domain row.
type Aliases struct {
	src     AliasSource
	maxHops int
	c       *cache[[]string]
	onError func(error)
}

// NewAliases resolves through src, at most maxHops alias rows deep. The
// answers are cached for ttl as the limits are.
//
// onError gets each failed query once, also one whose earlier answer stays
// in use.
//
// The address of a recipient is partly chosen by the sender, so in a domain
// with a catch-all row every invented address resolves. Such an answer is
// the answer of the @domain row, and it takes no entry of its own: only the
// @domain row is kept. The cache therefore holds the alias rows of the
// table that mail went to, one entry for each domain, and the addresses
// without an alias row from the last two ttl.
func NewAliases(src AliasSource, maxHops int, ttl time.Duration, onError func(error)) *Aliases {
	return &Aliases{src: src, maxHops: maxHops, c: newCache[[]string](ttl), onError: onError}
}

// Resolve returns where rcpt counts. An error (a loop, too many hops, or a
// query without an earlier answer) gives Key rcpt.
func (a *Aliases) Resolve(ctx context.Context, rcpt string) (Target, error) {
	if a.src == nil {
		return Target{Key: rcpt}, nil
	}
	var found []string
	if err := a.walk(ctx, rcpt, nil, &found); err != nil {
		return Target{Key: rcpt}, err
	}
	if len(found) == 1 {
		return Target{Key: found[0]}, nil
	}
	return Target{Key: rcpt, Several: true}, nil
}

// walk adds to found the mailboxes addr goes to. path is the chain of
// aliases that led to addr.
func (a *Aliases) walk(ctx context.Context, addr string, path []string, found *[]string) error {
	if slices.Contains(path, addr) {
		return fmt.Errorf("%w: %s", ErrAliasLoop, strings.Join(append(path, addr), " > "))
	}
	targets, err := a.targets(ctx, addr)
	if err != nil {
		return err
	}
	// No row, or a row to itself: addr is a mailbox.
	if len(targets) == 0 || (len(targets) == 1 && targets[0] == addr) {
		if !slices.Contains(*found, addr) {
			*found = append(*found, addr)
		}
		return nil
	}
	if len(path) >= a.maxHops {
		return fmt.Errorf("%w (alias_max_hops %d): %s", ErrAliasHops, a.maxHops, strings.Join(append(path, addr), " > "))
	}
	for _, t := range targets {
		if t == addr {
			// A row that lists itself among others: addr is also a mailbox.
			if !slices.Contains(*found, addr) {
				*found = append(*found, addr)
			}
			continue
		}
		if err := a.walk(ctx, t, append(slices.Clip(path), addr), found); err != nil {
			return err
		}
	}
	return nil
}

// targets returns the alias answer of addr from the cache or the database.
func (a *Aliases) targets(ctx context.Context, addr string) ([]string, error) {
	p := policy[[]string]{
		// An alias row is a row of the table: a finite set, kept as the
		// limits of the senders are. No row: not pinned.
		pin: func(v []string) bool { return len(v) > 0 },
	}
	if dom := domainRow(addr); dom != "" {
		p.keep = func(v []string) bool {
			// A row to itself is a mailbox row of its own.
			if len(v) == 1 && v[0] == addr {
				return true
			}
			// The answer of the @domain row takes no entry of its own.
			d, ok := a.get(ctx, dom, func([]string) bool { return true })
			return !ok || !slices.Equal(d, v)
		}
	}
	e, err, cached := a.c.get(ctx, addr, func(ctx context.Context) ([]string, error) { return a.src.Targets(ctx, addr) }, p)
	if err != nil && !cached {
		a.onError(err)
	}
	if !e.good {
		if err == nil {
			err = e.err
		}
		return nil, fmt.Errorf("alias_sql_query: %w", err)
	}
	return e.v, nil
}

// get is the good answer of key, if there is one.
func (a *Aliases) get(ctx context.Context, key string, pin func([]string) bool) ([]string, bool) {
	e, err, cached := a.c.get(ctx, key, func(ctx context.Context) ([]string, error) { return a.src.Targets(ctx, key) }, policy[[]string]{pin: pin})
	if err != nil && !cached {
		a.onError(err)
	}
	return e.v, e.good
}

// domainRow is the @domain key of addr, or "" when addr is a @domain row or
// has no domain.
func domainRow(addr string) string {
	i := strings.LastIndexByte(addr, '@')
	if i <= 0 || i == len(addr)-1 {
		return ""
	}
	return addr[i:]
}
