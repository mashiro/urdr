package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
)

// ViewSchema creates the tables of Views in the current schema, unless they
// exist. Run it with the application's own migrations:
//
//	pool.Exec(ctx, pgreceipts.ViewSchema)
//
// All Views of a database share them. The evidence says what a generation's own
// tables hold, so never drop, truncate or restore one without the other.
//
//go:embed views.sql
var ViewSchema string

// Views keeps the evidence of tracked Views in the PostgreSQL database that
// holds their tables. It implements urdr.ViewStore. Embed it in the type that
// holds the application's queries, or use it as it is:
//
//	views := pgreceipts.NewViews(pool)
//	list := urdr.NewTrackedView(app, "order-list", "v1", views)
type Views struct{ pool *pgxpool.Pool }

var _ urdr.ViewOmissionStore[pgx.Tx] = (*Views)(nil)

// NewViews returns the evidence in the tables of ViewSchema, which the pool's
// search path must find.
func NewViews(pool *pgxpool.Pool) *Views {
	if pool == nil {
		panic("postgres: nil pool")
	}
	return &Views{pool}
}

// Transact runs fn in a transaction, and again when PostgreSQL ends it because
// of a deadlock or a conflict with another one.
func (s *Views) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	return transact(ctx, s.pool, fn)
}

// Snapshot runs fn in a read-only transaction whose statements all see the same
// commits. Its error has the code Unavailable when the connection broke.
func (s *Views) Snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	broken := false
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := fn(tx)
		broken = err != nil && ctx.Err() == nil && tx.Conn().IsClosed()
		return err
	})
	if broken {
		return connect.NewError(connect.CodeUnavailable, "postgres: the connection broke during a snapshot").WithCause(err)
	}
	return err
}

// Advance sets the source's epoch if the database has none or one of past, and
// returns the one it has then. A new epoch waits for the updates that run.
func (s *Views) Advance(ctx context.Context, tx pgx.Tx, source, epoch string, past []string) (stored string, err error) {
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_view_sources (source, epoch) VALUES ($1, $2) ON CONFLICT (source) DO NOTHING`, source, epoch); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE urdr_view_sources SET epoch = $2 WHERE source = $1 AND epoch = ANY($3)`, source, epoch, past); err != nil {
		return "", err
	}
	err = tx.QueryRow(ctx, `SELECT epoch FROM urdr_view_sources WHERE source = $1`, source).Scan(&stored)
	return stored, err
}

// SetEpoch closes the Views of a source to every process that opened the Cell
// in another epoch. Call it with the epoch of the restore, in each database of
// the application, before a process writes there again. It waits for the updates
// that run. Only the operator can choose between two copies of a Cell, so it
// asks nobody whether the epoch comes after the stored one.
func (s *Views) SetEpoch(ctx context.Context, source, epoch string) error {
	if source == "" || epoch == "" {
		return errors.New("postgres: SetEpoch needs a source and an epoch")
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO urdr_view_sources (source, epoch) VALUES ($1, $2)
		ON CONFLICT (source) DO UPDATE SET epoch = excluded.epoch`, source, epoch)
	return err
}

// Register stores g, or returns the generation that has its name.
func (s *Views) Register(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration) (urdr.ViewGeneration, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_view_generations (view, generation, id, source, epoch, contract)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (view, generation) DO NOTHING`,
		g.View, g.Name, g.ID, g.Source, g.Epoch, g.Contract); err != nil {
		return urdr.ViewGeneration{}, err
	}
	stored := urdr.ViewGeneration{View: g.View, Name: g.Name}
	err := tx.QueryRow(ctx, `SELECT id, source, epoch, contract FROM urdr_view_generations WHERE view = $1 AND generation = $2`,
		g.View, g.Name).Scan(&stored.ID, &stored.Source, &stored.Epoch, &stored.Contract)
	return stored, err
}

// Publish makes g public unless the View has a public generation. The row of the
// View orders those who publish its first one.
func (s *Views) Publish(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration) error {
	if err := lockGeneration(ctx, tx, g); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO urdr_views (view, public_id) VALUES ($1, $2) ON CONFLICT (view) DO NOTHING`, g.View, g.ID)
	return err
}

// holdGeneration finds a generation only as it was registered and in the epoch
// of its source. It keeps both from changing until the transaction ends.
const holdGeneration = `SELECT FROM urdr_view_generations g JOIN urdr_view_sources s USING (source, epoch)
	WHERE g.view = $1 AND g.generation = $2 AND g.id = $3 AND source = $4 AND epoch = $5 AND g.contract = $6 FOR SHARE`

func lockGeneration(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration) error {
	if found, err := tx.Exec(ctx, holdGeneration, g.View, g.Name, g.ID, g.Source, g.Epoch, g.Contract); err != nil {
		return err
	} else if found.RowsAffected() == 0 {
		return errNotHeld(g)
	}
	return nil
}

func errNotHeld(g urdr.ViewGeneration) error {
	return fmt.Errorf("postgres: this database does not hold generation %q of View %q in the epoch and as this process registered it: restart the process", g.Name, g.View)
}

// Claim records the positions and returns the new ones. It waits for another
// transaction that has claimed one of them and has not ended. A shared lock on
// the rows of the generation and its source keeps them from changing until tx
// ends.
func (s *Views) Claim(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, positions []string) ([]string, error) {
	var b pgx.Batch
	b.Queue(holdGeneration, g.View, g.Name, g.ID, g.Source, g.Epoch, g.Contract)
	b.Queue(`INSERT INTO urdr_view_results (view, generation_id, position, result)
		SELECT $1, $2, unnest($3::text[]), $4 ON CONFLICT DO NOTHING RETURNING position`,
		g.View, g.ID, positions, resultNames[urdr.ViewApplied])
	results := tx.SendBatch(ctx, &b)
	fresh, err := func() ([]string, error) {
		if found, err := results.Exec(); err != nil {
			return nil, err
		} else if found.RowsAffected() == 0 {
			return nil, errNotHeld(g)
		}
		rows, err := results.Query()
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowTo[string])
	}()
	if closed := results.Close(); err == nil {
		err = closed
	}
	return fresh, err
}

// Omit records a prohibition under the same key as Claim. The generation
// must be public and still belong to the current epoch of the source.
func (s *Views) Omit(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, position string) (urdr.ViewResult, error) {
	if err := lockGeneration(ctx, tx, g); err != nil {
		return 0, err
	}
	found, err := tx.Exec(ctx, `SELECT FROM urdr_views WHERE view = $1 AND public_id = $2 FOR SHARE`, g.View, g.ID)
	if err != nil {
		return 0, err
	}
	if found.RowsAffected() == 0 {
		return 0, fmt.Errorf("postgres: generation %q of View %q is not public", g.Name, g.View)
	}

	inserted, err := tx.Exec(ctx, `INSERT INTO urdr_view_results (view, generation_id, position, result)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, g.View, g.ID, position, resultNames[urdr.ViewOmitted])
	if err != nil {
		return 0, err
	}
	if inserted.RowsAffected() == 1 {
		return urdr.ViewOmitted, nil
	}

	// Read in a new statement. A competing transaction may have committed
	// after the INSERT took its snapshot.
	var stored string
	if err := tx.QueryRow(ctx, `SELECT result FROM urdr_view_results
		WHERE view = $1 AND generation_id = $2 AND position = $3`, g.View, g.ID, position).Scan(&stored); err != nil {
		return 0, err
	}
	return viewResult(stored)
}

// Evidence reads the epoch of own's source, the View's public generation, the
// generation of own's name and the results of the positions.
func (s *Views) Evidence(ctx context.Context, tx pgx.Tx, own urdr.ViewGeneration, positions []string) (urdr.ViewEvidence, error) {
	e := urdr.ViewEvidence{Results: map[string]urdr.ViewResult{}}
	var id, source, epoch, contract *string
	err := tx.QueryRow(ctx, `SELECT coalesce((SELECT p.generation FROM urdr_views v
			JOIN urdr_view_generations p ON p.view = v.view AND p.id = v.public_id WHERE v.view = $1), ''),
			coalesce((SELECT s.epoch FROM urdr_view_sources s WHERE s.source = $3), ''),
			g.id, g.source, g.epoch, g.contract
		FROM (VALUES (1)) one LEFT JOIN urdr_view_generations g ON g.view = $1 AND g.generation = $2`,
		own.View, own.Name, own.Source).Scan(&e.Public, &e.Epoch, &id, &source, &epoch, &contract)
	if err != nil {
		return urdr.ViewEvidence{}, err
	}
	if id == nil {
		return e, nil
	}
	e.Generation = urdr.ViewGeneration{View: own.View, Name: own.Name, ID: *id, Source: *source, Epoch: *epoch, Contract: *contract}
	if len(positions) == 0 {
		return e, nil
	}
	rows, err := tx.Query(ctx, `SELECT position, result FROM urdr_view_results
		WHERE view = $1 AND generation_id = $2 AND position = ANY($3)`, own.View, *id, positions)
	if err != nil {
		return urdr.ViewEvidence{}, err
	}
	var position, stored string
	_, err = pgx.ForEachRow(rows, []any{&position, &stored}, func() error {
		result, err := viewResult(stored)
		if err == nil {
			e.Results[position] = result
		}
		return err
	})
	return e, err
}

var resultNames = map[urdr.ViewResult]string{urdr.ViewApplied: "applied", urdr.ViewOmitted: "omitted"}

func viewResult(stored string) (urdr.ViewResult, error) {
	for result, name := range resultNames {
		if name == stored {
			return result, nil
		}
	}
	return 0, fmt.Errorf("postgres: unknown result %q", stored)
}
