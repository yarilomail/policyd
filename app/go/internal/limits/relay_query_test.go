package limits

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

// relayAliasQuery is the alias query of yarilo-postfix (mysql-aliases.cf),
// with bound parameters: the alias row of the address, else the mailbox
// itself, else the catch-all of the domain. The stand value and the example
// in helm/values.yaml must be this text; yarilo-postfix holds the same text
// in its own test.
const relayAliasQuery = "SELECT goto FROM alias WHERE address = %s AND active = '1'" +
	" UNION ALL SELECT username FROM mailbox WHERE username = %s AND active = '1'" +
	" AND NOT EXISTS (SELECT 1 FROM alias WHERE address = %s AND active = '1')" +
	" UNION ALL SELECT goto FROM alias WHERE address = CONCAT('@', %d) AND active = '1'" +
	" AND NOT EXISTS (SELECT 1 FROM alias WHERE address = %s AND active = '1')" +
	" AND NOT EXISTS (SELECT 1 FROM mailbox WHERE username = %s AND active = '1')"

// pgAliasQuery is the same query for PostgreSQL and SQLite. policyd binds
// %d as a parameter, and PostgreSQL cannot tell the type of a parameter
// inside CONCAT; '@' || %d gives it text.
var pgAliasQuery = strings.Replace(relayAliasQuery, "CONCAT('@', %d)", "'@' || %d", 1)

// aliasQueryFor is the text of alias_sql_query for driver.
func aliasQueryFor(driver string) string {
	if driver == "mysql" {
		return relayAliasQuery
	}
	return pgAliasQuery
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// The stand value of alias_sql_query is the relay query, word for word.
func TestStandAliasQueryIsTheRelayQuery(t *testing.T) {
	b, err := os.ReadFile("../../../../helm_values/values-sandbox.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Config struct {
			AliasSQLQuery string `yaml:"alias_sql_query"`
		} `yaml:"config"`
	}
	if err := yaml.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	if got := oneLine(v.Config.AliasSQLQuery); got != relayAliasQuery {
		t.Fatalf("stand alias_sql_query:\n%s\nwant the relay query:\n%s", got, relayAliasQuery)
	}
}

// The example in the comment of alias_sql_query in helm/values.yaml is the
// relay query too.
func TestValuesExampleIsTheRelayQuery(t *testing.T) {
	b, err := os.ReadFile("../../../../helm/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// The example is the run of "  #   " lines right after its lead line.
	var lines []string
	in := false
	for _, l := range strings.Split(string(b), "\n") {
		switch {
		case strings.HasSuffix(l, "else the catch-all of the domain:"):
			in = true
		case in && strings.HasPrefix(l, "  #   "):
			lines = append(lines, strings.TrimPrefix(l, "  #   "))
		case in:
			in = false
		}
	}
	if got := oneLine(strings.Join(lines, " ")); got != relayAliasQuery {
		t.Fatalf("values.yaml example:\n%s\nwant the relay query:\n%s", got, relayAliasQuery)
	}
}

// The parameters bind in this order in both texts: the address three
// times, the domain, the address twice.
func TestRelayAliasQueryParameters(t *testing.T) {
	q, err := ParseQuery("mysql", relayAliasQuery)
	if err != nil {
		t.Fatal(err)
	}
	if string(q.order) != "sssdss" || strings.Count(q.text, "?") != 6 {
		t.Fatalf("order %q, text %q", q.order, q.text)
	}
	pq, err := ParseQuery("postgres", pgAliasQuery)
	if err != nil {
		t.Fatal(err)
	}
	if string(pq.order) != "sssdss" || !strings.Contains(pq.text, "'@' || $4") || strings.Contains(pq.text, "CONCAT") {
		t.Fatalf("postgres order %q, text %q", pq.order, pq.text)
	}
	if a := q.args("u40@d.test"); fmt.Sprint(a) != "[u40@d.test u40@d.test u40@d.test d.test u40@d.test u40@d.test]" {
		t.Fatalf("args = %v", a)
	}
}

// The four cases of the alias query on each database, with the text of that
// database: an alias to another mailbox, a mailbox with no alias row, a
// mailbox with an alias row to another address, and an invented address in
// a domain with a catch-all. active = '1' is compared with a numeric and
// with a boolean active column.
func TestRelayAliasQueryOnEachDatabase(t *testing.T) {
	for _, td := range testDBs(t) {
		for _, col := range []struct {
			typ     string
			on, off any
		}{{"SMALLINT", 1, 0}, {"BOOLEAN", true, false}} {
			sfx := fmt.Sprintf("_%d", time.Now().UnixNano())
			atab, mtab := "alias"+sfx, "mbx"+sfx
			name := "VARCHAR(320)"
			if td.driver == "sqlite" {
				name = "TEXT"
			}
			td.exec("CREATE TABLE " + atab + " (address " + name + " PRIMARY KEY, goto TEXT NOT NULL, active " + col.typ + " NOT NULL)")
			td.exec("CREATE TABLE " + mtab + " (username " + name + " PRIMARY KEY, active " + col.typ + " NOT NULL)")
			t.Cleanup(func() {
				_, _ = td.db.Exec("DROP TABLE " + atab)
				_, _ = td.db.Exec("DROP TABLE " + mtab)
			})
			for _, r := range []struct {
				addr, goTo string
				active     any
			}{
				{"@d.test", "u1@d.test", col.on},      // the catch-all of the domain
				{"u2@d.test", "u2@d.test", col.on},    // a mailbox with a row to itself
				{"fwd@d.test", "u2@d.test", col.on},   // an alias to another mailbox
				{"u3@d.test", "out@d.test", col.on},   // a mailbox with an alias row to another address
				{"gone@d.test", "u2@d.test", col.off}, // an inactive alias
			} {
				td.exec("INSERT INTO "+atab+" (address, goto, active) VALUES (?, ?, ?)", r.addr, r.goTo, r.active)
			}
			for _, m := range []string{"u1@d.test", "u2@d.test", "u3@d.test", "u40@d.test", "out@d.test"} {
				td.exec("INSERT INTO "+mtab+" (username, active) VALUES (?, ?)", m, col.on)
			}
			td.exec("INSERT INTO "+mtab+" (username, active) VALUES (?, ?)", "off@d.test", col.off)
			text := strings.NewReplacer("FROM alias ", "FROM "+atab+" ", "FROM mailbox ", "FROM "+mtab+" ").Replace(aliasQueryFor(td.driver))
			q, err := ParseQuery(td.driver, text)
			if err != nil {
				t.Fatal(err)
			}
			a := NewAliases(NewAliasSQL(NewSQL(td.db, td.query, 5*time.Second), q), 5, time.Minute,
				func(err error) { t.Errorf("%s %s: query error %v", td.driver, col.typ, err) })
			for _, tc := range []struct{ rcpt, key, why string }{
				{"fwd@d.test", "u2@d.test", "an alias to another mailbox counts on that mailbox"},
				{"u40@d.test", "u40@d.test", "a mailbox with no alias row counts on itself, not on the catch-all"},
				{"u3@d.test", "out@d.test", "the alias row of a mailbox wins over the mailbox"},
				{"nobody@d.test", "u1@d.test", "an invented address goes to the catch-all"},
				{"u2@d.test", "u2@d.test", "a row to itself still works"},
				{"gone@d.test", "u1@d.test", "an inactive alias is not used"},
				{"off@d.test", "u1@d.test", "an inactive mailbox is not used"},
			} {
				got, err := a.Resolve(context.Background(), tc.rcpt)
				if err != nil || got.Key != tc.key || got.Several {
					t.Errorf("%s %s %s = %+v, %v; want %s: %s", td.driver, col.typ, tc.rcpt, got, err, tc.key, tc.why)
				}
			}
		}
	}
}
