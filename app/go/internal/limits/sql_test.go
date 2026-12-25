package limits

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseQuery(t *testing.T) {
	for _, tc := range []struct {
		driver, in, want string
		order            string
	}{
		{"mysql", "SELECT a FROM t WHERE u = %s AND n = CONCAT('@', %d)", "SELECT a FROM t WHERE u = ? AND n = CONCAT('@', ?)", "sd"},
		{"sqlite", "SELECT %s, %s", "SELECT ?, ?", "ss"},
		{"postgres", "SELECT a WHERE u = %s OR n = '@' || %d OR v = %s", "SELECT a WHERE u = $1 OR n = '@' || $2 OR v = $3", "sds"},
		{"mysql", "SELECT a WHERE u = %s AND b LIKE 'x%%'", "SELECT a WHERE u = ? AND b LIKE 'x%'", "s"},
	} {
		q, err := ParseQuery(tc.driver, tc.in)
		if err != nil {
			t.Fatalf("%s %q: %v", tc.driver, tc.in, err)
		}
		if q.text != tc.want || string(q.order) != tc.order {
			t.Errorf("%s %q = %q %q, want %q %q", tc.driver, tc.in, q.text, q.order, tc.want, tc.order)
		}
	}
	for _, bad := range []string{"SELECT %d", "SELECT %s %x", "SELECT %s %", "SELECT 1"} {
		if _, err := ParseQuery("mysql", bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	a := Query{order: []byte("sds")}.args("alice@example.com")
	if a[0] != "alice@example.com" || a[1] != "example.com" || a[2] != "alice@example.com" {
		t.Errorf("args = %v", a)
	}
	if a := (Query{order: []byte("sd")}).args("alice"); a[0] != "alice" || a[1] != "" {
		t.Errorf("args of a login without @ = %v", a)
	}
}

func TestOpen(t *testing.T) {
	if _, err := Open("oracle", "x", 1); err == nil {
		t.Fatal("unknown driver accepted")
	}
	db, err := Open("postgres", "postgres://u:s3cret@127.0.0.1:1/db", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if s := db.Stats(); s.MaxOpenConnections != 3 || s.OpenConnections != 0 {
		t.Fatalf("stats = %+v: want a pool of 3 and no connection at open", s)
	}
}

// testDB is a database of one driver with the tables of Appendix C under
// names of its own, and limits_sql_query on them.
type testDB struct {
	driver string
	db     *sql.DB
	query  Query
	text   string // the query before ParseQuery
	lim    string // the name of the limits table
	exec   func(string, ...any)
}

// testDBs gives SQLite always, and MySQL and PostgreSQL when
// POLICYD_TEST_MYSQL and POLICYD_TEST_POSTGRES name a database the tests
// may write. POLICYD_REQUIRE_SQL=1 (CI) makes a missing one a failure.
func testDBs(t *testing.T) []testDB {
	t.Helper()
	out := []testDB{openTestDB(t, "sqlite", "file:"+filepath.Join(t.TempDir(), "users.db"))}
	for _, e := range []struct{ driver, env string }{{"mysql", "POLICYD_TEST_MYSQL"}, {"postgres", "POLICYD_TEST_POSTGRES"}} {
		dsn := os.Getenv(e.env)
		if dsn == "" {
			if os.Getenv("POLICYD_REQUIRE_SQL") == "1" {
				t.Fatalf("%s is not set and POLICYD_REQUIRE_SQL=1", e.env)
			}
			t.Logf("%s is not set: %s is not tested", e.env, e.driver)
			continue
		}
		out = append(out, openTestDB(t, e.driver, dsn))
	}
	return out
}

func openTestDB(t *testing.T, driver, dsn string) testDB {
	t.Helper()
	db, err := Open(driver, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	sfx := fmt.Sprintf("_%d", time.Now().UnixNano())
	mb, lim := "mailbox"+sfx, "policyd_limits"+sfx
	exec := func(q string, a ...any) {
		t.Helper()
		if driver == "postgres" {
			for i := 1; strings.Contains(q, "?"); i++ {
				q = strings.Replace(q, "?", fmt.Sprintf("$%d", i), 1)
			}
		}
		if _, err := db.Exec(q, a...); err != nil {
			t.Fatalf("%s: %s: %v", driver, q, err)
		}
	}
	name := "VARCHAR(320)"
	if driver == "sqlite" {
		name = "TEXT"
	}
	exec("CREATE TABLE " + mb + " (username " + name + " PRIMARY KEY, limits_enabled SMALLINT NOT NULL DEFAULT 1)")
	exec("CREATE TABLE " + lim + " (name " + name + " PRIMARY KEY, send_limit INT NULL, receive_limit INT NULL)")
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE " + mb); _, _ = db.Exec("DROP TABLE " + lim) })
	dom := "'@' || %d"
	if driver == "mysql" {
		dom = "CONCAT('@', %d)"
	}
	text := "SELECT (SELECT limits_enabled FROM " + mb + " WHERE username = %s) AS policyd_enabled," +
		" (SELECT send_limit FROM " + lim + " WHERE name = %s) AS policyd_send_mailbox," +
		" (SELECT receive_limit FROM " + lim + " WHERE name = %s) AS policyd_receive_mailbox," +
		" (SELECT send_limit FROM " + lim + " WHERE name = " + dom + ") AS policyd_send_domain," +
		" (SELECT receive_limit FROM " + lim + " WHERE name = " + dom + ") AS policyd_receive_domain"
	q, err := ParseQuery(driver, text)
	if err != nil {
		t.Fatal(err)
	}
	td := testDB{driver: driver, db: db, query: q, text: text, lim: lim, exec: exec}
	exec("INSERT INTO "+mb+" (username, limits_enabled) VALUES (?, 1), (?, 1), (?, 0), (?, 1)",
		"own@a.test", "dom@a.test", "off@a.test", "zero@a.test")
	exec("INSERT INTO "+lim+" (name, send_limit, receive_limit) VALUES (?, 50, NULL), (?, 200, 900), (?, 0, NULL)",
		"own@a.test", "@a.test", "zero@a.test")
	return td
}

// The cascade over the Appendix C query, on each database.
func TestCascadeOnEachDatabase(t *testing.T) {
	for _, td := range testDBs(t) {
		r := NewResolver(NewSQL(td.db, td.query, 5*time.Second), 300, 1000, 0)
		for _, tc := range []struct {
			addr    string
			enabled bool
			limit   int64
			level   string
		}{
			{"own@a.test", true, 50, LevelMailbox},
			{"dom@a.test", true, 200, LevelDomain},
			{"norow@a.test", true, 200, LevelDomain}, // no mailbox row: the domain limit still applies
			{"off@a.test", false, 200, LevelDomain},
			{"zero@a.test", true, 0, LevelMailbox}, // 0: no limit
			{"x@b.test", true, 300, LevelGlobal},
			{"alice", true, 300, LevelGlobal},
			{"x' OR '1'='1@a.test", true, 200, LevelDomain}, // the address is a parameter, not query text
		} {
			d := r.Send(context.Background(), tc.addr)
			if d.Err != nil || d.Enabled != tc.enabled || d.Limit != tc.limit || d.Level != tc.level {
				t.Errorf("%s %s = %+v, want enabled %v limit %d level %s", td.driver, tc.addr, d, tc.enabled, tc.limit, tc.level)
			}
		}
	}
}

func TestRowErrors(t *testing.T) {
	td := openTestDB(t, "sqlite", "file:"+filepath.Join(t.TempDir(), "users.db"))
	for _, tc := range []struct{ name, query, want string }{
		{"missing column", "SELECT 1 AS policyd_enabled WHERE %s = %s", "no column policyd_send_mailbox"},
		{"negative", "SELECT -1 AS policyd_enabled, NULL AS policyd_send_mailbox, NULL AS policyd_receive_mailbox, NULL AS policyd_send_domain, NULL AS policyd_receive_domain WHERE %s IS NOT NULL", "below 0"},
		{"not an integer", "SELECT 'many' AS policyd_enabled, NULL AS policyd_send_mailbox, NULL AS policyd_receive_mailbox, NULL AS policyd_send_domain, NULL AS policyd_receive_domain WHERE %s IS NOT NULL", "not an integer"},
		{"no row", "SELECT 1 AS policyd_enabled, 2 AS policyd_send_mailbox, 3 AS policyd_receive_mailbox, 4 AS policyd_send_domain, 5 AS policyd_receive_domain WHERE %s = 'nobody'", ""},
		{"bad sql", "SELEC %s", "syntax"},
	} {
		q, err := ParseQuery("sqlite", tc.query)
		if err != nil {
			t.Fatal(err)
		}
		row, err := NewSQL(td.db, q, time.Second).Lookup(context.Background(), "a@b.c")
		if tc.want == "" {
			if err != nil || row != (Row{}) {
				t.Errorf("%s: %+v, %v: want an empty row", tc.name, row, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error with %q", tc.name, err, tc.want)
		}
	}
	for _, x := range []any{int32(4), int16(5), true, false, []byte("6"), "7"} {
		if v, err := toValue(x); err != nil || !v.Set {
			t.Errorf("toValue(%T %v) = %+v, %v", x, x, v, err)
		}
	}
	if _, err := toValue(1.5); err == nil {
		t.Error("toValue(float) accepted")
	}
	if _, err := toValue([]byte("x")); err == nil {
		t.Error("toValue([]byte x) accepted")
	}
}

// All sql_max_conns connections are busy: the query waits for one at most
// sql_timeout, then fails, and the global limit applies.
func TestBusyPoolWaitsAtMostTheTimeout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.db")
	td := openTestDB(t, "sqlite", "file:"+path)
	db, err := Open("sqlite", "file:"+path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	held, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	r := NewResolver(NewSQL(db, td.query, 200*time.Millisecond), 300, 1000, 0)
	start := time.Now()
	d := r.Send(context.Background(), "own@a.test")
	took := time.Since(start)
	if d.Err == nil || d.Limit != 300 || d.Level != LevelGlobal {
		t.Fatalf("busy pool = %+v, want an error and the global limit", d)
	}
	if took < 150*time.Millisecond || took > time.Second {
		t.Fatalf("waited %v, want about sql_timeout (200ms)", took)
	}
	_ = held.Close()
	if d := r.Send(context.Background(), "own@a.test"); d.Err != nil || d.Limit != 50 {
		t.Fatalf("free pool = %+v, want the mailbox limit 50", d)
	}
}

// policyd_send_blocked is optional: the query without it works and blocks
// nobody; with it, NULL and 0 block nobody and any other number blocks.
func TestSendBlockedColumnOnEachDatabase(t *testing.T) {
	for _, td := range testDBs(t) {
		td.exec("ALTER TABLE " + td.lim + " ADD COLUMN send_blocked INT NULL")
		td.exec("INSERT INTO "+td.lim+" (name, send_limit, send_blocked) VALUES (?, 50, 1), (?, 50, -1), (?, 50, 0), (?, 50, NULL)",
			"one@a.test", "minus@a.test", "unblocked@a.test", "null@a.test")
		with, err := ParseQuery(td.driver, td.text+", (SELECT send_blocked FROM "+td.lim+" WHERE name = %s) AS policyd_send_blocked")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name    string
			q       Query
			addr    string
			blocked bool
		}{
			{"without the column", td.query, "one@a.test", false},
			{"1", with, "one@a.test", true},
			{"-1", with, "minus@a.test", true},
			{"0", with, "unblocked@a.test", false},
			{"NULL", with, "null@a.test", false},
			{"no row", with, "x@b.test", false},
		} {
			r := NewResolver(NewSQL(td.db, tc.q, 5*time.Second), 300, 1000, 0)
			d := r.Send(context.Background(), tc.addr)
			if d.Err != nil || d.Blocked != tc.blocked {
				t.Errorf("%s %s: %+v, want blocked %v", td.driver, tc.name, d, tc.blocked)
			}
			if rd := r.Receive(context.Background(), tc.addr); rd.Blocked {
				t.Errorf("%s %s: receive is blocked: %+v", td.driver, tc.name, rd)
			}
		}
	}
}
