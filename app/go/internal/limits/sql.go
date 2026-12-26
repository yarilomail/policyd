// Package limits reads the mailbox and domain limits from the user database
// and computes which level applies: mailbox, then domain, then global.
package limits

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// The five fields limits_sql_query returns, by column name.
const (
	colEnabled        = "policyd_enabled"
	colSendMailbox    = "policyd_send_mailbox"
	colReceiveMailbox = "policyd_receive_mailbox"
	colSendDomain     = "policyd_send_domain"
	colReceiveDomain  = "policyd_receive_domain"
	// colSendBlocked is optional: a query that does not return it blocks
	// nobody.
	colSendBlocked = "policyd_send_blocked"
)

var columns = []string{colEnabled, colSendMailbox, colReceiveMailbox, colSendDomain, colReceiveDomain}

// driverName maps sql_driver to the database/sql driver name.
var driverName = map[string]string{"mysql": "mysql", "postgres": "pgx", "sqlite": "sqlite"}

// Value is one field of the row: Set is false for NULL, a missing row or a
// missing column.
type Value struct {
	N   int64
	Set bool
}

// Row is the answer of limits_sql_query for one address.
type Row struct {
	Enabled        Value
	SendMailbox    Value
	ReceiveMailbox Value
	SendDomain     Value
	ReceiveDomain  Value
	// SendBlocked is policyd_send_blocked: any number but 0 blocks sending.
	SendBlocked Value
}

// Query is a query with %s (the address) and %d (its domain) turned into the
// bound parameters of the driver. The address never becomes query text.
type Query struct {
	text  string
	order []byte // 's' or 'd' for each parameter, in order
}

// ParseQuery turns %s and %d of q into the parameters of driver: "?" for
// MySQL and SQLite, "$1", "$2" for PostgreSQL. "%%" is a literal "%"; any
// other "%" sequence is an error, so a typo fails at load.
func ParseQuery(driver, q string) (Query, error) {
	var b strings.Builder
	var order []byte
	for i := 0; i < len(q); i++ {
		if q[i] != '%' {
			b.WriteByte(q[i])
			continue
		}
		if i+1 == len(q) {
			return Query{}, errors.New("ends in a lone %")
		}
		i++
		switch q[i] {
		case '%':
			b.WriteByte('%')
		case 's', 'd':
			order = append(order, q[i])
			if driver == "postgres" {
				b.WriteString("$" + strconv.Itoa(len(order)))
			} else {
				b.WriteByte('?')
			}
		default:
			return Query{}, fmt.Errorf("unknown %%%c: use %%s (address), %%d (domain) or %%%%", q[i])
		}
	}
	if !strings.ContainsRune(string(order), 's') {
		return Query{}, errors.New("has no %s")
	}
	return Query{text: b.String(), order: order}, nil
}

func (q Query) args(addr string) []any {
	domain := ""
	if i := strings.LastIndexByte(addr, '@'); i >= 0 {
		domain = addr[i+1:]
	}
	a := make([]any, len(q.order))
	for i, o := range q.order {
		if o == 's' {
			a[i] = addr
		} else {
			a[i] = domain
		}
	}
	return a
}

// Open opens the database pool: at most maxConns connections, kept open
// between queries. It does not connect: policyd starts without the database.
func Open(driver, dsn string, maxConns int) (*sql.DB, error) {
	name, ok := driverName[driver]
	if !ok {
		return nil, fmt.Errorf("limits: sql_driver %q: want mysql, postgres or sqlite", driver)
	}
	db, err := sql.Open(name, dsn)
	if err != nil {
		// A driver error can repeat the DSN, which holds the password.
		return nil, errors.New("limits: sql_dsn cannot be used by the " + driver + " driver")
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	return db, nil
}

// SQL runs limits_sql_query.
type SQL struct {
	db      *sql.DB
	query   Query
	timeout time.Duration
}

// NewSQL runs q on db; each query, the wait for a free connection included,
// gets at most timeout.
func NewSQL(db *sql.DB, q Query, timeout time.Duration) *SQL {
	return &SQL{db: db, query: q, timeout: timeout}
}

// Lookup returns the row of addr. No row gives a Row with nothing set.
func (s *SQL) Lookup(ctx context.Context, addr string) (Row, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, s.query.text, s.query.args(addr)...)
	if err != nil {
		return Row{}, err
	}
	defer func() { _ = rows.Close() }()
	names, err := rows.Columns()
	if err != nil {
		return Row{}, err
	}
	at := map[string]int{}
	for i, n := range names {
		at[strings.ToLower(n)] = i
	}
	for _, c := range columns {
		if _, ok := at[c]; !ok {
			return Row{}, fmt.Errorf("limits_sql_query returns no column %s", c)
		}
	}
	if !rows.Next() {
		return Row{}, rows.Err()
	}
	raw := make([]any, len(names))
	ptr := make([]any, len(names))
	for i := range raw {
		ptr[i] = &raw[i]
	}
	if err := rows.Scan(ptr...); err != nil {
		return Row{}, err
	}
	var r Row
	for _, f := range []struct {
		col string
		v   *Value
	}{
		{colEnabled, &r.Enabled}, {colSendMailbox, &r.SendMailbox}, {colReceiveMailbox, &r.ReceiveMailbox},
		{colSendDomain, &r.SendDomain}, {colReceiveDomain, &r.ReceiveDomain},
	} {
		v, err := toValue(raw[at[f.col]])
		if err != nil {
			return Row{}, fmt.Errorf("limits_sql_query column %s: %w", f.col, err)
		}
		*f.v = v
	}
	if i, ok := at[colSendBlocked]; ok {
		n, set, err := toInt(raw[i])
		if err != nil {
			return Row{}, fmt.Errorf("limits_sql_query column %s: %w", colSendBlocked, err)
		}
		r.SendBlocked = Value{N: n, Set: set}
	}
	return r, rows.Err()
}

// toValue reads a limit column: an integer of 0 or more.
func toValue(x any) (Value, error) {
	n, set, err := toInt(x)
	if err != nil || !set {
		return Value{}, err
	}
	if n < 0 {
		return Value{}, fmt.Errorf("%d is below 0", n)
	}
	return Value{N: n, Set: true}, nil
}

// toInt reads an integer column as each driver gives it; set is false for
// NULL.
func toInt(x any) (int64, bool, error) {
	var n int64
	switch v := x.(type) {
	case nil:
		return 0, false, nil
	case int64:
		n = v
	case int32:
		n = int64(v)
	case int16:
		n = int64(v)
	case bool:
		if v {
			n = 1
		}
	case []byte:
		p, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("%q is not an integer", v)
		}
		n = p
	case string:
		p, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("%q is not an integer", v)
		}
		n = p
	default:
		return 0, false, fmt.Errorf("type %T is not an integer", x)
	}
	return n, true, nil
}
