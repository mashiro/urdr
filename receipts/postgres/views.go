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

var (
	_ urdr.ViewOmissionStore[pgx.Tx] = (*Views)(nil)
	_ urdr.ViewErasureStore[pgx.Tx]  = (*Views)(nil)
)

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

// Register stores g, or returns the generation that has its name. It also makes
// the row of the View, which every update locks.
func (s *Views) Register(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration) (urdr.ViewGeneration, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_views (view) VALUES ($1) ON CONFLICT (view) DO NOTHING`, g.View); err != nil {
		return urdr.ViewGeneration{}, err
	}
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

var stageNames = map[urdr.ViewSwitchStage]string{urdr.ViewFrozen: "frozen", urdr.ViewPublished: "published", urdr.ViewAborted: "aborted"}

// Lock reads the row of the View and locks it, also when nobody has registered
// a generation yet.
func (s *Views) Lock(ctx context.Context, tx pgx.Tx, view string) (urdr.ViewAuthority, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_views (view) VALUES ($1) ON CONFLICT (view) DO NOTHING`, view); err != nil {
		return urdr.ViewAuthority{}, err
	}
	var a urdr.ViewAuthority
	var stage string
	if err := tx.QueryRow(ctx, `SELECT coalesce(public_id, ''), retired, erasures, coalesce(operation, ''), operation_number, coalesce(stage, ''),
			coalesce(from_id, ''), coalesce(to_id, ''), erasures_at_freeze, coalesce(reconciled, '') FROM urdr_views WHERE view = $1 FOR UPDATE`, view).
		Scan(&a.Public, &a.Retired, &a.Erasures, &a.Switch.Operation, &a.Switch.Number, &stage, &a.Switch.From, &a.Switch.To, &a.Switch.Erasures, &a.Reconciled); err != nil {
		return urdr.ViewAuthority{}, err
	}
	if stage == "" {
		return a, nil
	}
	for known, name := range stageNames {
		if name == stage {
			a.Switch.Stage = known
			return a, nil
		}
	}
	return urdr.ViewAuthority{}, fmt.Errorf("postgres: unknown stage %q of a switch", stage)
}

// Save changes the row that Lock has locked.
func (s *Views) Save(ctx context.Context, tx pgx.Tx, view string, a urdr.ViewAuthority) error {
	stage, known := stageNames[a.Switch.Stage]
	if !known && a.Switch != (urdr.ViewSwitchRecord{}) {
		return fmt.Errorf("postgres: unknown stage %d of a switch", a.Switch.Stage)
	}
	changed, err := tx.Exec(ctx, `UPDATE urdr_views SET public_id = nullif($2, ''), retired = coalesce($3::text[], '{}'), erasures = $4, operation = nullif($5, ''),
			operation_number = $6, stage = nullif($7, ''), from_id = nullif($8, ''), to_id = nullif($9, ''), erasures_at_freeze = $10, reconciled = nullif($11, '') WHERE view = $1`,
		view, a.Public, a.Retired, a.Erasures, a.Switch.Operation, a.Switch.Number, stage, a.Switch.From, a.Switch.To, a.Switch.Erasures, a.Reconciled)
	if err == nil && changed.RowsAffected() == 0 {
		err = fmt.Errorf("postgres: save the authority of View %q after Lock", view)
	}
	return err
}

// holdGeneration finds a generation only as it was registered, in the epoch of
// its source and while the View lets it write. It keeps all three from changing
// until the transaction ends.
const holdGeneration = `SELECT v.public_id IS NOT DISTINCT FROM g.id
	FROM urdr_view_sources s JOIN urdr_views v ON v.view = $1 JOIN urdr_view_generations g USING (source, epoch)
	WHERE g.view = $1 AND g.generation = $2 AND g.id = $3 AND source = $4 AND epoch = $5 AND g.contract = $6
		AND g.id <> ALL(v.retired) AND (v.stage = 'frozen' AND g.id IN (v.from_id, v.to_id)) IS NOT TRUE FOR SHARE`

func errNotHeld(g urdr.ViewGeneration) error {
	return fmt.Errorf("postgres: generation %q of View %q may not write: a switch froze it, it is retired, or this database does not hold it in the epoch and as this process registered it", g.Name, g.View)
}

// Claim records the positions and returns the new ones. It waits for another
// transaction that has claimed one of them and has not ended. A shared lock on
// the rows of the View, the generation and its source keeps them from changing
// until tx ends.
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
	return s.omit(ctx, tx, g, position, true)
}

// RestoreOmission restores a confirmed exclusion even in a private generation.
// It leaves an erased event alone.
func (s *Views) RestoreOmission(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, position string) (urdr.ViewResult, error) {
	var erased bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM urdr_view_generations g
		JOIN urdr_view_results r ON r.view = g.view AND r.generation_id = g.id
		WHERE g.view = $1 AND r.position = $2 AND r.result = $3)`, g.View, position, resultNames[urdr.ViewErased]).Scan(&erased); err != nil {
		return 0, err
	}
	if erased {
		return urdr.ViewErased, nil
	}
	return s.omit(ctx, tx, g, position, false)
}

func (s *Views) omit(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, position string, requirePublic bool) (urdr.ViewResult, error) {
	var public bool
	err := tx.QueryRow(ctx, holdGeneration, g.View, g.Name, g.ID, g.Source, g.Epoch, g.Contract).Scan(&public)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, errNotHeld(g)
	}
	if err != nil {
		return 0, err
	}
	if requirePublic && !public {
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

// Erase marks the positions as erased in every generation of the View. Lock keeps
// out the updates that could claim one of them meanwhile.
func (s *Views) Erase(ctx context.Context, tx pgx.Tx, view string, e urdr.ViewErasure) (generations []urdr.ViewGeneration, done bool, err error) {
	recorded, err := tx.Exec(ctx, `INSERT INTO urdr_view_erasures (view, epoch, operation) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, view, e.Epoch, e.Operation)
	if err != nil || recorded.RowsAffected() == 0 {
		return nil, err == nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_view_results (view, generation_id, position, result)
		SELECT $1, g.id, p.position, $3 FROM urdr_view_generations g, unnest($2::text[]) AS p (position) WHERE g.view = $1
		ON CONFLICT (view, generation_id, position) DO UPDATE SET result = excluded.result`, view, e.Positions, resultNames[urdr.ViewErased]); err != nil {
		return nil, false, err
	}
	rows, err := tx.Query(ctx, `SELECT view, generation, id, source, epoch, contract FROM urdr_view_generations WHERE view = $1 ORDER BY generation`, view)
	if err != nil {
		return nil, false, err
	}
	generations, err = pgx.CollectRows(rows, pgx.RowToStructByPos[urdr.ViewGeneration])
	return generations, false, err
}

// Evidence reads the epoch of own's source, the View's public generation, the
// generation of own's name and the results of the positions.
func (s *Views) Evidence(ctx context.Context, tx pgx.Tx, own urdr.ViewGeneration, positions []string) (urdr.ViewEvidence, error) {
	e := urdr.ViewEvidence{Results: map[string]urdr.ViewResult{}}
	var id, source, epoch, contract *string
	err := tx.QueryRow(ctx, `SELECT coalesce((SELECT p.generation FROM urdr_views v
			JOIN urdr_view_generations p ON p.view = v.view AND p.id = v.public_id WHERE v.view = $1), ''),
			coalesce((SELECT s.epoch FROM urdr_view_sources s WHERE s.source = $3), ''),
			coalesce((SELECT v.reconciled FROM urdr_views v WHERE v.view = $1), ''),
			g.id, g.source, g.epoch, g.contract
		FROM (VALUES (1)) one LEFT JOIN urdr_view_generations g ON g.view = $1 AND g.generation = $2`,
		own.View, own.Name, own.Source).Scan(&e.Public, &e.Epoch, &e.Reconciled, &id, &source, &epoch, &contract)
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

var resultNames = map[urdr.ViewResult]string{urdr.ViewApplied: "applied", urdr.ViewOmitted: "omitted", urdr.ViewErased: "erased"}

func viewResult(stored string) (urdr.ViewResult, error) {
	for result, name := range resultNames {
		if name == stored {
			return result, nil
		}
	}
	return 0, fmt.Errorf("postgres: unknown result %q", stored)
}
