package sqlite

import (
	"context"
	"database/sql"
	"strconv"
	"sync"
)

// maxStmts bounds how many statements stmts keeps prepared; past it, the
// others run unprepared.
const maxStmts = 256

// stmts keeps the store's statements prepared. SQLite parses a statement
// each time it runs one unprepared, which takes longer than running most
// of the store's; a prepared statement is parsed once on each connection
// that runs it.
type stmts struct {
	db *sql.DB

	mu sync.Mutex
	// m holds the prepared statements by their SQL, and nil for those being
	// prepared.
	m      map[string]*sql.Stmt
	closed bool
	// preparing counts the statements being prepared, which close waits
	// for: one still preparing would open a connection after the store
	// closed.
	preparing sync.WaitGroup
}

// get returns the statement prepared for query, or nil when it is not
// prepared yet. It is then prepared in the background, not on a connection
// the caller waits for: a caller in a transaction may hold the last one.
func (c *stmts) get(query string) *sql.Stmt {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	st, ok := c.m[query]
	if ok || len(c.m) >= maxStmts {
		return st
	}
	c.m[query] = nil
	c.preparing.Go(func() { c.prepare(query) })
	return nil
}

func (c *stmts) prepare(query string) {
	st, err := c.db.Prepare(query)
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err != nil:
		// Tried again on its next run: a table it names may not exist yet.
		delete(c.m, query)
	case c.closed:
		_ = st.Close()
	default:
		c.m[query] = st
	}
}

func (c *stmts) close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	// Unlocked, as a statement being prepared takes the lock when done.
	c.preparing.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, st := range c.m {
		if st != nil {
			_ = st.Close()
		}
	}
}

// prepared runs statements on a transaction, or on the database when tx is
// nil, through the store's prepared statements.
type prepared struct {
	stmts *stmts
	tx    *sql.Tx
}

// on runs statements on tx, or on the database when tx is nil, prepared.
func (s *Store) on(tx *sql.Tx) prepared {
	return prepared{stmts: &s.stmts, tx: tx}
}

// stmt returns the prepared statement for query, bound to the transaction,
// or nil.
func (p prepared) stmt(ctx context.Context, query string) *sql.Stmt {
	st := p.stmts.get(query)
	if st != nil && p.tx != nil {
		st = p.tx.StmtContext(ctx, st)
	}
	return st
}

func (p prepared) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if st := p.stmt(ctx, query); st != nil {
		return st.QueryContext(ctx, args...)
	}
	if p.tx != nil {
		return p.tx.QueryContext(ctx, query, args...)
	}
	return p.stmts.db.QueryContext(ctx, query, args...)
}

func (p prepared) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if st := p.stmt(ctx, query); st != nil {
		return st.QueryRowContext(ctx, args...)
	}
	if p.tx != nil {
		return p.tx.QueryRowContext(ctx, query, args...)
	}
	return p.stmts.db.QueryRowContext(ctx, query, args...)
}

func (p prepared) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if st := p.stmt(ctx, query); st != nil {
		return st.ExecContext(ctx, args...)
	}
	if p.tx != nil {
		return p.tx.ExecContext(ctx, query, args...)
	}
	return p.stmts.db.ExecContext(ctx, query, args...)
}

// limitTo is a LIMIT clause of n rows, or of all of them when n is -1.
// The number is part of the statement rather than a parameter: SQLite
// plans with a LIMIT's parameter, so it prepares a statement again
// whenever that parameter is bound, which costs what not preparing it
// would.
func limitTo(n int) string {
	return " LIMIT " + strconv.Itoa(n)
}
