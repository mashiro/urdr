package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mashiro/urdr/store/sqlstore"
)

// Dialect is PostgreSQL for urdr's default adapter, store/sqlstore: the
// adapter every SQL database gets, on PostgreSQL, where New is the faster
// one made for it. It is here for databases that speak PostgreSQL's
// protocol and SQL without all that New asks of it (LISTEN, advisory
// locks in transactions, transaction ids in commit order), and for
// testing sqlstore.
//
//	db := stdlib.OpenDBFromPool(pool)
//	s := sqlstore.New(db, postgres.Dialect)
//
// Its tables have the names of New's and other columns, so the two do not
// share a database.
var Dialect sqlstore.Dialect = dialect{}

//go:embed dialect.sql
var dialectSchema string

type dialect struct{}

// Rebind implements sqlstore.Dialect: each ? becomes $n.
func (dialect) Rebind(query string) string {
	var b strings.Builder
	n := 0
	for i := 0; i < len(query); i++ {
		if query[i] != '?' {
			b.WriteByte(query[i])
			continue
		}
		n++
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(n))
	}
	return b.String()
}

// Schema implements sqlstore.Dialect.
func (dialect) Schema() []string {
	var stmts []string
	for stmt := range strings.SplitSeq(dialectSchema, ";\n") {
		if strings.TrimSpace(stmt) != "" {
			stmts = append(stmts, stmt)
		}
	}
	return stmts
}

// TransactionalDDL implements sqlstore.Dialect.
func (dialect) TransactionalDDL() bool { return true }

// Now implements sqlstore.Dialect: the clock itself, not the
// transaction's start.
func (dialect) Now() string {
	return `CAST(extract(epoch FROM clock_timestamp()) * 1000000 AS bigint)`
}

// InsertIgnore implements sqlstore.Dialect.
func (dialect) InsertIgnore(insert string) string { return insert + ` ON CONFLICT DO NOTHING` }

// Upsert implements sqlstore.Dialect.
func (dialect) Upsert(insert string, keys, set []string) string {
	sets := make([]string, len(set))
	for i, c := range set {
		sets[i] = c + ` = excluded.` + c
	}
	return insert + ` ON CONFLICT (` + strings.Join(keys, ", ") + `) DO UPDATE SET ` + strings.Join(sets, ", ")
}

// Insert implements sqlstore.Dialect.
func (dialect) Insert(ctx context.Context, q sqlstore.Querier, insert, id string, args ...any) (int64, int64, error) {
	var key int64
	err := q.QueryRowContext(ctx, insert+` RETURNING `+id, args...).Scan(&key)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return key, 1, nil
}

// IsUniqueViolation implements sqlstore.Dialect.
func (dialect) IsUniqueViolation(err error) bool { return isUniqueViolation(err, "") }

// IsDeadlock implements sqlstore.Dialect.
func (dialect) IsDeadlock(err error) bool {
	pgErr := new(pgconn.PgError)
	return errors.As(err, &pgErr) && (pgErr.Code == "40P01" || pgErr.Code == "40001")
}

// IsTransient implements sqlstore.Dialect.
func (dialect) IsTransient(err error) bool { return isTransient(err) }

// sessionLock is the SQL naming the advisory lock named by $1.
const sessionLock = `hashtextextended($1, 0)`

// Lock implements sqlstore.Dialect.
func (dialect) Lock(ctx context.Context, conn *sql.Conn, name string) error {
	_, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(`+sessionLock+`)`, name)
	return err
}

// TryLock implements sqlstore.Dialect.
func (dialect) TryLock(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	var ok bool
	err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(`+sessionLock+`)`, name).Scan(&ok)
	return ok, err
}

// Unlock implements sqlstore.Dialect.
func (dialect) Unlock(ctx context.Context, conn *sql.Conn, name string) error {
	var ok bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_advisory_unlock(`+sessionLock+`)`, name).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errors.New("postgres: the session did not hold the lock " + name)
	}
	return nil
}
