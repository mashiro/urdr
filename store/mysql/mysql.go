// Package mysql is urdr's MySQL adapter: the default adapter
// (store/sqlstore) in MySQL's dialect, on github.com/go-sql-driver/mysql.
// It is made for MySQL 8.4, with InnoDB tables and one server taking the
// writes.
//
// Events get their positions from AUTO_INCREMENT and their order from the
// sequencer (see sqlstore), so nothing depends on the order transactions
// commit in. MySQL's DDL commits the transaction it runs in, so a
// projection's tables with WithSchema are rebuilt in a database of their
// own beside the application's (urdr_rebuild_, digests of the two names
// and a number of the rebuild's own), on a
// connection whose default database it is, and then renamed into the
// application's in one RENAME TABLE: the application's SQL names its
// tables without a database, and the account needs CREATE and DROP on
// those databases.
//
// Names, ids and keys are VARCHAR columns, sized so that their indexes
// fit InnoDB's 3072 bytes: a stream's type is at most 128 characters and
// its id 512, a projection's or reactor's name 255, a snapshot's state
// version 64, a command id 764 and a reactor's timer (the reactor's
// name, the command's full name and the timer's id together) 766. A
// longer value is refused with MySQL's error 1406 (docs/API.md §13 lists
// the limits).
package mysql

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlstore"
)

//go:embed schema.sql
var schema string

// Store stores urdr's events in MySQL.
type Store struct {
	*sqlstore.Store
}

var _ store.Store = (*Store)(nil)

// Option configures Open and New. It is the default adapter's
// (sqlstore.Option), so the options below are sqlstore's, under names a
// MySQL application imports from here.
type Option = sqlstore.Option

// WithSignal makes the store announce its changes through the signal,
// and learn of the other processes' from it, in place of telling only
// this process's Listen calls (sqlstore.WithSignal).
func WithSignal(signal coord.Signal) Option { return sqlstore.WithSignal(signal) }

// WithLeases makes the store take the leases of what one process at a
// time should do (a reactor's partition, sequencing) from leases in place
// of MySQL's named locks, which each keep a connection while held
// (sqlstore.WithLeases).
func WithLeases(leases coord.Leases) Option { return sqlstore.WithLeases(leases) }

// WithSequenceAfter sets how long a process that is not the one
// sequencing leaves its own committed events to that one before it
// sequences them itself, 250 ms by default (sqlstore.WithSequenceAfter).
func WithSequenceAfter(d time.Duration) Option { return sqlstore.WithSequenceAfter(d) }

// Open returns a Store on the database the data source name (as
// github.com/go-sql-driver/mysql reads it) names, with the settings
// Connector makes.
func Open(dsn string, opts ...Option) (*Store, error) {
	c, err := Connector(dsn)
	if err != nil {
		return nil, err
	}
	return New(sql.OpenDB(c), opts...), nil
}

// Connector returns what opens connections to the database the data
// source name names, with what the Store needs of them, whatever the
// name says of these:
//
//   - transactions at READ COMMITTED;
//   - the session's time zone at UTC (time_zone, and the driver's loc):
//     the database's clock is read as a Unix time, which MySQL converts
//     from the session's zone, and gets wrong by an hour in the hour a
//     zone with daylight saving time repeats;
//   - a strict sql_mode (STRICT_ALL_TABLES, added to the server's or the
//     name's), so that a value longer than its column is refused rather
//     than cut; the name's sql_mode is one mode or a quoted list of them
//     (sql_mode=TRADITIONAL, sql_mode='ANSI,TRADITIONAL'), and Connector
//     fails on anything else;
//   - the rows a statement changed counted, not those it found
//     (clientFoundRows off);
//   - arguments put into the statements by the driver (one round trip
//     for each statement), and several statements in one string, as a
//     projection's WithSchema may hold.
//
// The application's own statements on these connections run with the
// same settings.
func Connector(dsn string) (driver.Connector, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	cfg.InterpolateParams = true
	cfg.MultiStatements = true
	cfg.ClientFoundRows = false
	cfg.Loc = time.UTC
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	cfg.Params["transaction_isolation"] = "'READ-COMMITTED'"
	cfg.Params["time_zone"] = "'+00:00'"
	mode := "@@sql_mode"
	if named, ok := cfg.Params["sql_mode"]; ok {
		if mode, err = modeLiteral(named); err != nil {
			return nil, err
		}
	}
	cfg.Params["sql_mode"] = "CONCAT(" + mode + ", ',STRICT_ALL_TABLES')"
	return mysql.NewConnector(cfg)
}

// modeLiteral is the data source name's sql_mode as a string literal:
// the driver puts the value into a SET statement as it is, where it may
// be a quoted list of modes or one bare word ('ANSI,TRADITIONAL',
// TRADITIONAL), and here it goes into CONCAT, where a bare word would
// name a column. Anything else is refused: it would be SQL to run on
// every connection.
func modeLiteral(value string) (string, error) {
	modes := strings.TrimSpace(value)
	if n := len(modes); n >= 2 && (modes[0] == '\'' || modes[0] == '"') && modes[n-1] == modes[0] {
		modes = modes[1 : n-1]
	} else if strings.Contains(modes, ",") || modes == "" {
		return "", fmt.Errorf("mysql: the data source name's sql_mode (%s) is neither one mode nor a quoted list of modes", value)
	}
	for _, c := range modes {
		if c != '_' && c != ',' && (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			return "", fmt.Errorf("mysql: the data source name's sql_mode (%s) is not a list of modes", value)
		}
	}
	return "'" + modes + "'", nil
}

// New returns a Store on the database, whose connections are a
// Connector's or set up as one's are; Migrate fails when they are not.
func New(db *sql.DB, opts ...Option) *Store {
	return &Store{sqlstore.New(db, Dialect, opts...)}
}

// Close closes the database.
func (s *Store) Close() error { return s.DB().Close() }

// Migrate implements store.Store. MySQL commits the transaction of a
// statement that creates a table, so urdr's tables are created before
// the transaction also runs in, and tables also creates stay when it
// fails. It fails when the connections are not set up as Connector's
// are.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	const use = ": open the database with mysql.Open or mysql.Connector"
	var level, zone, mode, charset string
	if err := s.DB().QueryRowContext(ctx, `SELECT @@transaction_isolation, @@session.time_zone, @@session.sql_mode, @@character_set_connection`).
		Scan(&level, &zone, &mode, &charset); err != nil {
		return err
	}
	switch {
	case level != "READ-COMMITTED":
		return fmt.Errorf("mysql: the connections' transaction_isolation is %s, not READ-COMMITTED%s", level, use)
	case zone != "+00:00" && zone != "UTC":
		return fmt.Errorf("mysql: the connections' time_zone is %s, not +00:00%s", zone, use)
	case !strings.Contains(mode, "STRICT_ALL_TABLES") && !strings.Contains(mode, "STRICT_TRANS_TABLES"):
		return fmt.Errorf("mysql: the connections' sql_mode (%s) is not strict%s", mode, use)
	case charset != "utf8mb4":
		return fmt.Errorf("mysql: the connections' character set is %s, not utf8mb4: leave charset out of the data source name", charset)
	}
	if err := s.Store.Migrate(ctx, also); err != nil {
		return err
	}
	// A statement that changes nothing must report no row: the store
	// tells by it that another process moved a position first.
	res, err := s.DB().ExecContext(ctx, `UPDATE urdr_schema SET digest = digest`)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		return errors.Join(err, errors.New("mysql: the connections count the rows a statement found, not those it changed (clientFoundRows)"+use))
	}
	return nil
}

// Dialect is MySQL for urdr's default adapter.
var Dialect sqlstore.Dialect = dialect{}

type dialect struct{}

var (
	_ sqlstore.Dialect   = dialect{}
	_ sqlstore.Rebuilder = dialect{}
)

// Rebind implements sqlstore.Dialect: MySQL's placeholders are ?.
func (dialect) Rebind(query string) string { return query }

// Schema implements sqlstore.Dialect.
func (dialect) Schema() []string {
	var stmts []string
	for stmt := range strings.SplitSeq(schema, ";\n") {
		if strings.TrimSpace(stmt) != "" {
			stmts = append(stmts, stmt)
		}
	}
	return stmts
}

// TransactionalDDL implements sqlstore.Dialect.
func (dialect) TransactionalDDL() bool { return false }

// Now implements sqlstore.Dialect: the clock itself, not the statement's
// start. SYSDATE is in the session's time zone, which UNIX_TIMESTAMP
// converts from: the connections' is UTC (Connector), where no hour
// comes twice.
func (dialect) Now() string { return `CAST(UNIX_TIMESTAMP(SYSDATE(6)) * 1000000 AS SIGNED)` }

// InsertIgnore implements sqlstore.Dialect. It names the first column as
// what to leave as it is, rather than INSERT IGNORE, which also turns
// other errors into warnings.
func (dialect) InsertIgnore(insert string) string {
	open := strings.Index(insert, "(")
	end := strings.IndexAny(insert[open:], ",)")
	column := strings.TrimSpace(insert[open+1 : open+end])
	return insert + ` ON DUPLICATE KEY UPDATE ` + column + ` = ` + column
}

// Upsert implements sqlstore.Dialect.
func (dialect) Upsert(insert string, _, set []string) string {
	sets := make([]string, len(set))
	for i, c := range set {
		sets[i] = c + ` = new.` + c
	}
	return insert + ` AS new ON DUPLICATE KEY UPDATE ` + strings.Join(sets, ", ")
}

// Insert implements sqlstore.Dialect.
func (dialect) Insert(ctx context.Context, q sqlstore.Querier, insert, _ string, args ...any) (int64, int64, error) {
	res, err := q.ExecContext(ctx, insert, args...)
	if err != nil {
		return 0, 0, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return 0, 0, err
	}
	id, err := res.LastInsertId()
	return id, n, err
}

// IsUniqueViolation implements sqlstore.Dialect.
func (dialect) IsUniqueViolation(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1062
}

// IsDeadlock implements sqlstore.Dialect.
func (dialect) IsDeadlock(err error) bool {
	me := new(mysql.MySQLError)
	return errors.As(err, &me) && me.Number == 1213
}

// IsTransient implements sqlstore.Dialect.
func (dialect) IsTransient(err error) bool {
	if me := new(mysql.MySQLError); errors.As(err, &me) {
		switch me.Number {
		case 1205, 1213, 3572, // lock wait timeout, deadlock, NOWAIT's lock not available
			1040, 1203, // too many connections
			1053, 1077, 1078, 1079, 3169: // shutting down, the session was killed
			return true
		}
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) {
		return true
	}
	// A connection that failed while opening or mid-statement. An EOF or
	// a network error a handler gets from elsewhere is not told apart
	// from the database's.
	var netErr net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &netErr)
}

// lockName is the SQL naming the lock named by the placeholder: GET_LOCK's
// names are the server's, not the database's, and at most 64 characters.
const lockName = `CONCAT('urdr:', SHA2(CONCAT(DATABASE(), ':', ?), 224))`

// Lock implements sqlstore.Dialect. It asks a second at a time, so that a
// wait ends with ctx rather than with the lock.
func (d dialect) Lock(ctx context.Context, conn *sql.Conn, name string) error {
	for {
		ok, err := d.getLock(ctx, conn, name, 1)
		if err != nil || ok {
			return err
		}
	}
}

// TryLock implements sqlstore.Dialect.
func (d dialect) TryLock(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	return d.getLock(ctx, conn, name, 0)
}

func (dialect) getLock(ctx context.Context, conn *sql.Conn, name string, seconds int) (bool, error) {
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(`+lockName+`, ?)`, name, seconds).Scan(&got); err != nil {
		return false, err
	}
	return got.Int64 == 1, ctx.Err()
}

// Unlock implements sqlstore.Dialect.
func (dialect) Unlock(ctx context.Context, conn *sql.Conn, name string) error {
	var released sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT RELEASE_LOCK(`+lockName+`)`, name).Scan(&released); err != nil {
		return err
	}
	if released.Int64 != 1 {
		return errors.New("mysql: the session did not hold the lock " + name)
	}
	return nil
}

// Guard implements sqlstore.Dialect: the session's wait_timeout, which
// ends a session that sends no statement for that long, in a transaction
// or not, and so rolls its transaction back and releases its locks. The
// session's own is kept in a variable of the session for Unguard.
func (dialect) Guard(ctx context.Context, conn *sql.Conn, d time.Duration) error {
	seconds := max(int64((d+time.Second-1)/time.Second), 1)
	_, err := conn.ExecContext(ctx, `
		SET @urdr_wait_timeout = @@session.wait_timeout,
		    SESSION wait_timeout = CAST(LEAST(@@session.wait_timeout, ?) AS UNSIGNED)`, seconds)
	return err
}

// Unguard implements sqlstore.Dialect.
func (dialect) Unguard(ctx context.Context, conn *sql.Conn) error {
	_, err := conn.ExecContext(ctx, `SET SESSION wait_timeout = @urdr_wait_timeout`)
	return err
}

// quote quotes an identifier.
func quote(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

// marker names the table that tells that the swap with the token
// happened.
func marker(token string) string { return "urdr_swapped_" + token }

// RebuildPrefix begins the names of the databases in which the
// projections of the application's database are rebuilt: urdr_rebuild_,
// a digest of the database's name, and _. A digest of the projection's
// name follows, and a number of the rebuild's own.
func RebuildPrefix(database string) string {
	sum := sha256.Sum256([]byte(database))
	return "urdr_rebuild_" + hex.EncodeToString(sum[:8]) + "_"
}

// Shadow implements sqlstore.Rebuilder: the shadow is a database beside
// the connection's, named RebuildPrefix of that one's name, a digest of
// the projection's, and a number of its own. The databases of the
// projection's earlier rebuilds, which have the first two, are dropped.
func (dialect) Shadow(ctx context.Context, conn *sql.Conn, projection string) (sqlstore.Shadow, error) {
	failed := func(err error) error {
		return fmt.Errorf("mysql: making the database to rebuild %s in (the account needs CREATE and DROP on urdr_rebuild_%%): %w", projection, err)
	}
	var main, charset, collation string
	if err := conn.QueryRowContext(ctx, `SELECT DATABASE(), @@character_set_database, @@collation_database`).Scan(&main, &charset, &collation); err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(projection))
	prefix := RebuildPrefix(main) + hex.EncodeToString(sum[:12])
	rows, err := conn.QueryContext(ctx, `SELECT schema_name FROM information_schema.schemata WHERE LEFT(schema_name, ?) = ?`, len(prefix), prefix)
	if err != nil {
		return nil, err
	}
	var left []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return nil, err
		}
		left = append(left, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	for _, name := range left {
		if _, err := conn.ExecContext(ctx, `DROP DATABASE IF EXISTS `+quote(name)); err != nil {
			return nil, failed(err)
		}
	}
	own := make([]byte, 4)
	_, _ = rand.Read(own)
	sh := &shadow{conn: conn, main: main, name: prefix + "_" + hex.EncodeToString(own)}
	for _, stmt := range []string{
		`CREATE DATABASE ` + quote(sh.name) + ` CHARACTER SET ` + charset + ` COLLATE ` + collation,
		`USE ` + quote(sh.name),
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return nil, failed(err)
		}
	}
	return sh, nil
}

// Swapped implements sqlstore.Rebuilder.
func (dialect) Swapped(ctx context.Context, q sqlstore.Querier, token string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`,
		marker(token)).Scan(&n)
	return n > 0, err
}

// Forget implements sqlstore.Rebuilder.
func (dialect) Forget(ctx context.Context, q sqlstore.Querier, token string) error {
	_, err := q.ExecContext(ctx, `DROP TABLE IF EXISTS `+quote(marker(token)))
	return err
}

// Swaps implements sqlstore.Rebuilder.
func (dialect) Swaps(ctx context.Context, q sqlstore.Querier) ([]string, error) {
	prefix := marker("")
	rows, err := q.QueryContext(ctx, `
		SELECT table_name FROM information_schema.tables
		WHERE table_schema = DATABASE() AND LEFT(table_name, ?) = ?`, len(prefix), prefix)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tokens []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, err
		}
		tokens = append(tokens, strings.TrimPrefix(table, prefix))
	}
	return tokens, rows.Err()
}

// shadow is the database a projection's tables are built in.
type shadow struct {
	conn       *sql.Conn
	main, name string
}

// Resume implements sqlstore.Shadow.
func (sh *shadow) Resume(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `START TRANSACTION`)
	return err
}

// swapWait is how long the RENAME TABLE that puts a projection's tables
// in place waits for the transactions using the old ones (their metadata
// locks), during which it also holds back whatever uses them next.
const swapWait = 30 * time.Second

// Swap implements sqlstore.Shadow: one RENAME TABLE moves each old table
// into the shadow, each new one and the mark into the application's
// database.
//
// The RENAME TABLE is not cancelled with ctx: the driver cancels by
// closing the connection, and the server would go on with the statement,
// which could then happen after Swap has returned. It waits for the
// tables for swapWait at most, and Swap returns what the server answered:
// an error of the server's is the tables left as they were. Only when
// the connection fails is the outcome not known here, and then the
// session, and the lock it holds, last as long as the statement does.
func (sh *shadow) Swap(ctx context.Context, conn *sql.Conn, tables []string, token string) error {
	in := func(db, table string) string { return quote(db) + "." + quote(table) }
	// What comes before the RENAME TABLE is short, and bounded: on a
	// connection that hangs it would otherwise wait for good.
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	if _, err := conn.ExecContext(ctx, `CREATE TABLE `+in(sh.name, "urdr_swapped")+` (id INT NOT NULL PRIMARY KEY)`); err != nil {
		return err
	}
	renames := []string{in(sh.name, "urdr_swapped") + ` TO ` + in(sh.main, marker(token))}
	for i, table := range tables {
		var built, old int
		if err := conn.QueryRowContext(ctx, `
			SELECT (SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?),
			       (SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?)`,
			sh.name, table, sh.main, table).Scan(&built, &old); err != nil {
			return err
		}
		if built == 0 {
			return fmt.Errorf("mysql: the projection's SQL did not create the table %s it names (in the connection's default database)", table)
		}
		if old > 0 {
			renames = append(renames, in(sh.main, table)+` TO `+in(sh.name, fmt.Sprintf("urdr_old_%d", i)))
		}
		renames = append(renames, in(sh.name, table)+` TO `+in(sh.main, table))
	}
	var before int64
	if err := conn.QueryRowContext(ctx, `SELECT @@session.lock_wait_timeout`).Scan(&before); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `SET SESSION lock_wait_timeout = ?`, int64(swapWait/time.Second)); err != nil {
		return err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), swapWait+30*time.Second)
	defer cancel()
	_, err := conn.ExecContext(rctx, `RENAME TABLE `+strings.Join(renames, ", "))
	if _, rerr := conn.ExecContext(rctx, `SET SESSION lock_wait_timeout = ?`, before); rerr != nil {
		// Not back to the pool with another setting.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return err
}

// Close implements sqlstore.Shadow.
func (sh *shadow) Close(ctx context.Context) error {
	_, err := sh.conn.ExecContext(ctx, `DROP DATABASE IF EXISTS `+quote(sh.name))
	return err
}
