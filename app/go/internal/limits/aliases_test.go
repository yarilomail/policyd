package limits

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// aliasDB adds an alias table under a name of its own to td and returns
// the query of the relay (Appendix C) on it.
func aliasDB(t *testing.T, td testDB) Query {
	t.Helper()
	tab := fmt.Sprintf("alias_%d", time.Now().UnixNano())
	name, text := "VARCHAR(320)", "TEXT"
	if td.driver == "sqlite" {
		name = "TEXT"
	}
	td.exec("CREATE TABLE " + tab + " (address " + name + " PRIMARY KEY, goto " + text + " NOT NULL, active SMALLINT NOT NULL DEFAULT 1)")
	t.Cleanup(func() { _, _ = td.db.Exec("DROP TABLE " + tab) })
	for _, r := range [][3]any{
		{"@c.test", "catchall@c.test", 1},         // catch-all domain
		{"catchall@c.test", "catchall@c.test", 1}, // its mailbox
		{"real@c.test", "real@c.test", 1},         // a real mailbox there has its own row
		{"multi@a.test", "x@a.test, Y@a.test", 1}, // an alias to two mailboxes
		{"x@a.test", "x@a.test", 1},
		{"y@a.test", "y@a.test", 1},
		{"c1@a.test", "c2@a.test", 1}, // a chain
		{"c2@a.test", "c3@a.test", 1},
		{"c3@a.test", "c3@a.test", 1},
		{"l1@a.test", "l2@a.test", 1}, // a loop
		{"l2@a.test", "l1@a.test", 1},
		{"off@a.test", "x@a.test", 0}, // not active: as if absent
	} {
		td.exec("INSERT INTO "+tab+" (address, goto, active) VALUES (?, ?, ?)", r[0], r[1], r[2])
	}
	dom := "'@' || %d"
	if td.driver == "mysql" {
		dom = "CONCAT('@', %d)"
	}
	q, err := ParseQuery(td.driver, "SELECT goto FROM "+tab+" WHERE address = %s AND active = 1"+
		" UNION ALL SELECT goto FROM "+tab+" WHERE address = "+dom+" AND active = 1"+
		" AND NOT EXISTS (SELECT 1 FROM "+tab+" WHERE address = %s AND active = 1)")
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// The tests of step 3 of the plan, on each database, with the query of the
// relay.
func TestAliasesOnEachDatabase(t *testing.T) {
	for _, td := range testDBs(t) {
		var errs []error
		a := NewAliases(NewAliasSQL(NewSQL(td.db, td.query, 5*time.Second), aliasDB(t, td)), 5, time.Minute,
			func(err error) { errs = append(errs, err) })
		for _, tc := range []struct {
			rcpt, key string
			several   bool
			err       error
		}{
			{"invented@c.test", "catchall@c.test", false, nil}, // counts on the catch-all mailbox
			{"real@c.test", "real@c.test", false, nil},         // a real mailbox in that domain counts on itself
			{"catchall@c.test", "catchall@c.test", false, nil},
			{"multi@a.test", "multi@a.test", true, nil}, // several mailboxes: the alias address, the global limit
			{"c1@a.test", "c3@a.test", false, nil},      // a chain ends at its mailbox
			{"l1@a.test", "l1@a.test", false, ErrAliasLoop},
			{"off@a.test", "off@a.test", false, nil},       // an inactive row is not used
			{"nobody@b.test", "nobody@b.test", false, nil}, // no row: the address is the mailbox
		} {
			got, err := a.Resolve(context.Background(), tc.rcpt)
			if (tc.err == nil) != (err == nil) || (tc.err != nil && !errors.Is(err, tc.err)) {
				t.Errorf("%s %s: error %v, want %v", td.driver, tc.rcpt, err, tc.err)
			}
			if got.Key != tc.key || got.Several != tc.several {
				t.Errorf("%s %s = %+v, want key %s several %v", td.driver, tc.rcpt, got, tc.key, tc.several)
			}
		}
		if len(errs) != 0 {
			t.Errorf("%s: query errors %v", td.driver, errs)
		}
		// Too many hops: the chain c1 > c2 > c3 is two hops.
		short := NewAliases(NewAliasSQL(NewSQL(td.db, td.query, 5*time.Second), aliasDB(t, td)), 1, time.Minute, func(error) {})
		if got, err := short.Resolve(context.Background(), "c1@a.test"); !errors.Is(err, ErrAliasHops) || got.Key != "c1@a.test" {
			t.Errorf("%s: alias_max_hops 1 on a chain of two = %+v, %v", td.driver, got, err)
		}
	}
}

// A failed alias query: the address without an earlier answer is not
// known (it is not counted), the failure is reported once, and an earlier
// answer stays in use.
func TestAliasQueryFailure(t *testing.T) {
	src := &fakeAliases{rows: map[string][]string{"al@d": {"mb@d"}, "mb@d": {"mb@d"}}}
	var errs []error
	a := NewAliases(src, 5, time.Minute, func(err error) { errs = append(errs, err) })
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	a.c.now = func() time.Time { return now }
	if got, _ := a.Resolve(context.Background(), "al@d"); got.Key != "mb@d" {
		t.Fatalf("before the failure = %+v", got)
	}
	now = now.Add(time.Minute)
	src.fail(errors.New("down"))
	if got, err := a.Resolve(context.Background(), "al@d"); err != nil || got.Key != "mb@d" {
		t.Fatalf("known alias during the failure = %+v, %v: want the earlier answer", got, err)
	}
	got, err := a.Resolve(context.Background(), "new@d")
	if !errors.Is(err, ErrAliasUnknown) || got.Key != "" {
		t.Fatalf("new address during the failure = %+v, %v: want ErrAliasUnknown and no key", got, err)
	}
	n := len(errs)
	if n == 0 {
		t.Fatal("the failure was not reported")
	}
	if _, err := a.Resolve(context.Background(), "new@d"); err == nil || len(errs) != n {
		t.Fatalf("inside the ttl: %v, %d reports, want the cached failure and no new report", err, len(errs)-n)
	}
}

type fakeAliases struct {
	mu    sync.Mutex
	rows  map[string][]string
	err   error
	calls int
}

func (f *fakeAliases) Targets(_ context.Context, addr string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	if v, ok := f.rows[addr]; ok {
		return v, nil
	}
	// The relay query: the @domain row when the address has none.
	if i := strings.LastIndexByte(addr, '@'); i > 0 {
		return f.rows[addr[i:]], nil
	}
	return nil, nil
}

func (f *fakeAliases) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// The address of a recipient is chosen by the sender. In a catch-all
// domain 10 000 invented addresses take no entry of their own: the alias
// cache holds the @domain row and the catch-all mailbox, the limits cache
// holds the catch-all mailbox. All count on it.
func TestCatchAllDoesNotGrowTheCaches(t *testing.T) {
	src := &fakeAliases{rows: map[string][]string{"@c.test": {"catchall@c.test"}, "catchall@c.test": {"catchall@c.test"},
		"real@c.test": {"real@c.test"}}}
	a := NewAliases(src, 5, time.Minute, func(error) {})
	lim := &fakeSource{rows: map[string]Row{"catchall@c.test": {Enabled: set(1), ReceiveMailbox: set(50)}}}
	r := NewResolver(lim, 300, 1000, time.Minute)
	for i := 0; i < 10000; i++ {
		got, err := a.Resolve(context.Background(), fmt.Sprintf("x%d@c.test", i))
		if err != nil || got.Key != "catchall@c.test" {
			t.Fatalf("x%d@c.test = %+v, %v", i, got, err)
		}
		if d := r.Receive(context.Background(), got.Key); d.Limit != 50 {
			t.Fatalf("limit = %+v", d)
		}
	}
	_, _ = a.Resolve(context.Background(), "real@c.test")
	if n := a.c.size(); n != 3 {
		t.Fatalf("alias cache holds %d entries, want 3 (@c.test, catchall@c.test, real@c.test)", n)
	}
	if n := r.c.size(); n != 1 {
		t.Fatalf("limits cache holds %d entries, want 1 (catchall@c.test)", n)
	}
}

// The same on a real database, with the relay query.
func TestCatchAllDoesNotGrowTheCacheOnSQLite(t *testing.T) {
	td := openTestDB(t, "sqlite", "file:"+filepath.Join(t.TempDir(), "users.db"))
	a := NewAliases(NewAliasSQL(NewSQL(td.db, td.query, 5*time.Second), aliasDB(t, td)), 5, time.Minute, func(error) {})
	for i := 0; i < 200; i++ {
		if got, err := a.Resolve(context.Background(), fmt.Sprintf("x%d@c.test", i)); err != nil || got.Key != "catchall@c.test" {
			t.Fatalf("x%d@c.test = %+v, %v", i, got, err)
		}
	}
	if n := a.c.size(); n != 2 {
		t.Fatalf("alias cache holds %d entries, want 2 (@c.test, catchall@c.test)", n)
	}
}

// A recipient without a mailbox row is not pinned: its limits answer goes
// one ttl after it expired. A recipient with a mailbox row is pinned.
func TestRecipientWithoutMailboxRowIsNotPinned(t *testing.T) {
	lim := &fakeSource{rows: map[string]Row{"mb@d": {Enabled: set(1)}, "ext@x": {ReceiveDomain: set(9)}}}
	r := NewResolver(lim, 300, 1000, time.Minute)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r.c.now = func() time.Time { return now }
	_ = r.Receive(context.Background(), "mb@d")
	_ = r.Receive(context.Background(), "ext@x")
	now = now.Add(3 * time.Minute)
	_ = r.Receive(context.Background(), "other@d")
	if !r.c.has("mb@d") || r.c.has("ext@x") {
		t.Fatalf("after two ttl: mb@d %v, ext@x %v; want only the mailbox row kept", r.c.has("mb@d"), r.c.has("ext@x"))
	}
}

func TestReceiveCascade(t *testing.T) {
	lim := &fakeSource{rows: map[string]Row{
		"m@d": {Enabled: set(1), ReceiveMailbox: set(5), SendMailbox: set(1)},
		"d@d": {Enabled: set(1), ReceiveDomain: set(7)},
		"o@d": {Enabled: set(0)},
	}}
	r := NewResolver(lim, 300, 1000, 0)
	for _, tc := range []struct {
		addr    string
		enabled bool
		limit   int64
		level   string
	}{
		{"m@d", true, 5, LevelMailbox},
		{"d@d", true, 7, LevelDomain},
		{"o@d", false, 1000, LevelGlobal},
		{"n@d", true, 1000, LevelGlobal},
	} {
		if d := r.Receive(context.Background(), tc.addr); d.Enabled != tc.enabled || d.Limit != tc.limit || d.Level != tc.level {
			t.Errorf("%s = %+v, want %v %d %s", tc.addr, d, tc.enabled, tc.limit, tc.level)
		}
	}
	if d := NewResolver(nil, 300, 1000, 0).Receive(context.Background(), "a@b"); d.Limit != 1000 {
		t.Errorf("no database = %+v", d)
	}
}

func TestDomainRow(t *testing.T) {
	for in, want := range map[string]string{"a@b.c": "@b.c", "@b.c": "", "abc": "", "a@": ""} {
		if got := domainRow(in); got != want {
			t.Errorf("domainRow(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAliasEdges(t *testing.T) {
	// A row that lists itself among others: the address is one of the
	// mailboxes.
	src := &fakeAliases{rows: map[string][]string{"a@d": {"a@d", "b@d"}, "b@d": {"b@d"}}}
	a := NewAliases(src, 5, time.Minute, func(error) {})
	if got, err := a.Resolve(context.Background(), "a@d"); err != nil || !got.Several || got.Key != "a@d" {
		t.Errorf("a row to itself and another = %+v, %v", got, err)
	}
	// No alias query: the address is the mailbox.
	if got, err := NewAliases(nil, 5, time.Minute, nil).Resolve(context.Background(), "x@d"); err != nil || got.Key != "x@d" {
		t.Errorf("no alias query = %+v, %v", got, err)
	}
	// The @domain row fails: the answer of the address could be the
	// catch-all, so the address is not known, not counted and not cached;
	// the failure is reported.
	var errs []error
	dom := &domainFails{fakeAliases{rows: map[string][]string{"m@e": {"m2@e"}, "m2@e": {"m2@e"}}}}
	b := NewAliases(dom, 5, time.Minute, func(err error) { errs = append(errs, err) })
	if got, err := b.Resolve(context.Background(), "m@e"); !errors.Is(err, ErrAliasUnknown) || got.Key != "" {
		t.Errorf("with the @domain row failing = %+v, %v; want ErrAliasUnknown", got, err)
	}
	if len(errs) == 0 || b.c.has("m@e") {
		t.Errorf("errors %v, m@e cached %v: want the failure reported and no entry", errs, b.c.has("m@e"))
	}
	// A query error of the database.
	td := openTestDB(t, "sqlite", "file:"+filepath.Join(t.TempDir(), "users.db"))
	q, _ := ParseQuery("sqlite", "SELECT goto FROM no_such_table WHERE address = %s")
	if _, err := NewAliasSQL(NewSQL(td.db, td.query, time.Second), q).Targets(context.Background(), "a@b"); err == nil {
		t.Error("a missing table gave no error")
	}
}

type domainFails struct{ fakeAliases }

func (d *domainFails) Targets(ctx context.Context, addr string) ([]string, error) {
	if strings.HasPrefix(addr, "@") {
		return nil, errors.New("down")
	}
	return d.fakeAliases.Targets(ctx, addr)
}

// Behind a catch-all row the key is the @domain row, never the invented
// address: for several mailboxes and for a loop.
func TestCatchAllKeyIsTheDomainRow(t *testing.T) {
	src := &fakeAliases{rows: map[string][]string{
		"@many.test": {"x@a.test", "y@a.test"}, "x@a.test": {"x@a.test"}, "y@a.test": {"y@a.test"},
		"@loop.test": {"l1@a.test"}, "l1@a.test": {"l2@a.test"}, "l2@a.test": {"l1@a.test"},
		"own@many.test": {"x@a.test", "y@a.test", "z@a.test"}, "z@a.test": {"z@a.test"},
	}}
	a := NewAliases(src, 5, time.Minute, func(error) {})
	if got, err := a.Resolve(context.Background(), "invented@many.test"); err != nil || !got.Several || got.Key != "@many.test" {
		t.Errorf("catch-all to several = %+v, %v; want key @many.test", got, err)
	}
	if got, err := a.Resolve(context.Background(), "own@many.test"); err != nil || !got.Several || got.Key != "own@many.test" {
		t.Errorf("own row to several = %+v, %v; want its own key", got, err)
	}
	if got, err := a.Resolve(context.Background(), "invented@loop.test"); !errors.Is(err, ErrAliasLoop) || got.Key != "@loop.test" {
		t.Errorf("loop behind the catch-all = %+v, %v; want key @loop.test", got, err)
	}
}

// A target deeper on the chain without a known answer: the recipient is not
// known either.
func TestUnknownDeeperOnTheChain(t *testing.T) {
	src := &failsFor{fakeAliases: fakeAliases{rows: map[string][]string{"a@d": {"b@d"}, "@d": nil}}, addr: "b@d"}
	a := NewAliases(src, 5, time.Minute, func(error) {})
	if got, err := a.Resolve(context.Background(), "a@d"); !errors.Is(err, ErrAliasUnknown) || got.Key != "" {
		t.Fatalf("unknown target = %+v, %v; want ErrAliasUnknown", got, err)
	}
	if !a.CacheHas("a@d") || a.CacheHas("x@d") || a.CacheSize() != 3 {
		t.Fatalf("cache: a@d %v, %d entries; want a@d, @d and the failed b@d", a.CacheHas("a@d"), a.CacheSize())
	}
}

type failsFor struct {
	fakeAliases
	addr string
}

func (f *failsFor) Targets(ctx context.Context, addr string) ([]string, error) {
	if addr == f.addr {
		return nil, errors.New("down")
	}
	return f.fakeAliases.Targets(ctx, addr)
}
