package limits

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeSource struct {
	mu    sync.Mutex
	rows  map[string]Row
	err   error
	calls int
}

func (f *fakeSource) Lookup(_ context.Context, addr string) (Row, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.rows[addr], f.err
}

func set(n int64) Value { return Value{N: n, Set: true} }

func TestNoDatabaseGivesTheGlobalLimit(t *testing.T) {
	d := NewResolver(nil, 300, time.Minute).Send(context.Background(), "a@b.c")
	if !d.Enabled || d.Limit != 300 || d.Level != LevelGlobal || d.Err != nil {
		t.Fatalf("decision = %+v", d)
	}
}

func TestCascade(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{
		"m@d": {Enabled: set(1), SendMailbox: set(10), SendDomain: set(20)},
		"d@d": {Enabled: set(1), SendDomain: set(20), ReceiveMailbox: set(5)},
		"g@d": {Enabled: set(1), ReceiveDomain: set(7)},
		"o@d": {Enabled: set(0), SendMailbox: set(10)},
		"n@d": {SendDomain: set(0)},
	}}
	r := NewResolver(src, 300, 0)
	for _, tc := range []struct {
		addr    string
		enabled bool
		limit   int64
		level   string
	}{
		{"m@d", true, 10, LevelMailbox},
		{"d@d", true, 20, LevelDomain},
		{"g@d", true, 300, LevelGlobal}, // receive limits do not count for sending
		{"o@d", false, 10, LevelMailbox},
		{"n@d", true, 0, LevelDomain}, // no limits_enabled: enabled; domain 0: no limit
	} {
		if d := r.Send(context.Background(), tc.addr); d.Enabled != tc.enabled || d.Limit != tc.limit || d.Level != tc.level {
			t.Errorf("%s = %+v, want %v %d %s", tc.addr, d, tc.enabled, tc.limit, tc.level)
		}
	}
	src.err = errors.New("down")
	if d := r.Send(context.Background(), "m@d"); d.Err == nil || !d.Enabled || d.Limit != 300 || d.Level != LevelGlobal {
		t.Errorf("query error = %+v, want the global limit", d)
	}
}

func TestCacheKeepsEachAddressForTheTTL(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{"a@d": {SendMailbox: set(10)}}}
	r := NewResolver(src, 300, time.Minute)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r.now = func() time.Time { return now }

	if d := r.Send(context.Background(), "a@d"); d.Cached || d.Limit != 10 {
		t.Fatalf("first = %+v", d)
	}
	src.rows["a@d"] = Row{SendMailbox: set(99)}
	now = now.Add(59 * time.Second)
	if d := r.Send(context.Background(), "a@d"); !d.Cached || d.Limit != 10 || src.calls != 1 {
		t.Fatalf("inside the ttl = %+v, %d queries", d, src.calls)
	}
	now = now.Add(time.Second)
	if d := r.Send(context.Background(), "a@d"); d.Cached || d.Limit != 99 || src.calls != 2 {
		t.Fatalf("after the ttl = %+v, %d queries: a changed limit applies", d, src.calls)
	}

	// A failed query is kept too: one query for each address in the ttl.
	src.err = errors.New("down")
	_ = r.Send(context.Background(), "b@d")
	if d := r.Send(context.Background(), "b@d"); !d.Cached || d.Err == nil || d.Limit != 300 || src.calls != 3 {
		t.Fatalf("cached failure = %+v, %d queries", d, src.calls)
	}

	// Expired entries go: two ttl later only the new address is left.
	now = now.Add(2 * time.Minute)
	_ = r.Send(context.Background(), "c@d")
	r.mu.Lock()
	n := len(r.cache)
	r.mu.Unlock()
	if n != 1 {
		t.Fatalf("cache holds %d addresses, want 1", n)
	}
}

func TestNoCacheQueriesEveryTime(t *testing.T) {
	src := &fakeSource{}
	r := NewResolver(src, 300, 0)
	for i := 0; i < 3; i++ {
		if d := r.Send(context.Background(), "a@d"); d.Cached {
			t.Fatal("cached with sql_cache_ttl 0")
		}
	}
	if src.calls != 3 {
		t.Fatalf("%d queries, want 3", src.calls)
	}
}
