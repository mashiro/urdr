package urdr_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store/mysql"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// mysqlDB returns a fresh MySQL database for the test, with as many
// connections as the options give a PostgreSQL pool (8 by default).
func mysqlDB(t *testing.T, opts ...postgrestest.Option) *sql.DB {
	t.Helper()
	db := mysqlOpen(t, mysqltest.DSN(t))
	cfg := &pgxpool.Config{MaxConns: 8}
	for _, opt := range opts {
		opt(cfg)
	}
	db.SetMaxOpenConns(int(cfg.MaxConns))
	return db
}

// mysqlOpen opens the MySQL database the data source name names, closed
// when the test ends.
func mysqlOpen(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	// The tests read times from their own tables.
	if strings.Contains(dsn, "?") {
		dsn += "&parseTime=true"
	} else {
		dsn += "?parseTime=true"
	}
	c, err := mysql.Connector(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(translating{c})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// translating is a connector whose connections take the tests'
// statements, which are written for PostgreSQL, in MySQL's dialect.
type translating struct{ driver.Connector }

// Connect implements driver.Connector.
func (t translating) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := t.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return translatingConn{c}, nil
}

// translatingConn passes on what database/sql asks of the driver's
// connection, with the statements translated.
type translatingConn struct{ driver.Conn }

func (c translatingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	query, args = mysqlSQL(query, args)
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c translatingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	query, args = mysqlSQL(query, args)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c translatingConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	query, _ = mysqlSQL(query, nil)
	return c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
}

func (c translatingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func (c translatingConn) Ping(ctx context.Context) error {
	return c.Conn.(driver.Pinger).Ping(ctx)
}

func (c translatingConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c translatingConn) IsValid() bool {
	return c.Conn.(driver.Validator).IsValid()
}

func (c translatingConn) CheckNamedValue(v *driver.NamedValue) error {
	return c.Conn.(driver.NamedValueChecker).CheckNamedValue(v)
}

var (
	pgPlaceholder = regexp.MustCompile(`\$(\d+)`)
	pgUpsert      = regexp.MustCompile(`(?s)ON CONFLICT \([^)]*\) DO UPDATE SET`)
	pgInsertInto  = regexp.MustCompile(`INSERT INTO (\w+)`)
	pgText        = regexp.MustCompile(`\btext\b`)
)

// mysqlSQL translates what the tests' statements use of PostgreSQL's
// dialect: numbered placeholders, which may repeat, the types text (a
// key in MySQL needs a length) and timestamptz in CREATE TABLE, and ON
// CONFLICT ... DO UPDATE. The store's own statements have none of these.
func mysqlSQL(query string, args []driver.NamedValue) (string, []driver.NamedValue) {
	if pgPlaceholder.MatchString(query) {
		var ordered []driver.NamedValue
		query = pgPlaceholder.ReplaceAllStringFunc(query, func(m string) string {
			if n, _ := strconv.Atoi(m[1:]); n >= 1 && n <= len(args) {
				v := args[n-1]
				v.Ordinal = len(ordered) + 1
				ordered = append(ordered, v)
			}
			return "?"
		})
		if args != nil {
			args = ordered
		}
	}
	if strings.HasPrefix(strings.TrimSpace(query), "CREATE TABLE") {
		query = pgText.ReplaceAllString(query, "varchar(191)")
		query = strings.ReplaceAll(query, "timestamptz", "datetime(6)")
	}
	if pgUpsert.MatchString(query) {
		query = pgUpsert.ReplaceAllString(query, "ON DUPLICATE KEY UPDATE")
		if m := pgInsertInto.FindStringSubmatch(query); m != nil {
			query = strings.ReplaceAll(query, m[1]+".", "")
		}
	}
	return query, args
}

// cutMySQLTransactions cuts the connections of the test's database that
// are idle in a transaction, and returns how many they were. It waits for
// one: the server shows a connection as idle a moment after it answered.
func cutMySQLTransactions(t *testing.T, db *sql.DB) int {
	t.Helper()
	var ids []int64
	eventually(t, "a connection is idle in a transaction", func() bool {
		rows, err := db.QueryContext(t.Context(), `
			SELECT p.id FROM information_schema.innodb_trx x
			JOIN information_schema.processlist p ON p.id = x.trx_mysql_thread_id
			WHERE p.db = DATABASE() AND p.command = 'Sleep'`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		return len(ids) > 0
	})
	for _, id := range ids {
		if _, err := db.ExecContext(t.Context(), fmt.Sprintf(`KILL %d`, id)); err != nil {
			t.Fatal(err)
		}
	}
	return len(ids)
}
