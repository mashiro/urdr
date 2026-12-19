package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func partitionSource(ctx context.Context, s *Store) (string, error) {
	ok, err := s.migrated(ctx)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errors.New("postgres: migrate the directory and cells before enrollment")
	}
	return s.Source(ctx)
}

// A write holds a shared row lock through commit. Moving a partition takes
// the conflicting lock before reading history. Even a transaction using an
// older SERIALIZABLE snapshot must abort if the guard has since changed.
const fences = `
CREATE INDEX urdr_commands_stream ON urdr_commands(stream_type,stream_id);
CREATE FUNCTION urdr_check_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE typ text; id text;
BEGIN
 IF TG_TABLE_NAME IN ('urdr_unique','urdr_schedule','urdr_timers') THEN
  RAISE EXCEPTION 'urdr: unique claims and scheduling require a separate domain';
 END IF;
 IF TG_OP='DELETE' THEN
  typ:=OLD.stream_type; id:=OLD.stream_id;
 ELSE
  typ:=NEW.stream_type; id:=NEW.stream_id;
 END IF;
 IF TG_TABLE_NAME='urdr_commands' THEN
  IF NEW.second_type<>'' THEN RAISE EXCEPTION 'urdr: two-stream outcomes cannot move independently'; END IF;
  IF typ='' THEN RETURN NEW; END IF;
 END IF;
 PERFORM urdr_lock_owner(typ,id);
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE OR DELETE ON urdr_streams FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_snapshots FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_commands FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_deleted FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_unique FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_schedule FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_timers FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();`

// enroll serializes local setup across replicas. The directory can commit
// first, so installing the local guard must be safe to retry.
func (p partitionDomain) enroll(ctx context.Context, cell *Store, name, directory, source string) error {
	if err := pgx.BeginFunc(ctx, cell.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1970431090)`); err != nil {
			return err
		}
		var same bool
		err := tx.QueryRow(ctx, `SELECT value=json_build_array($1::text,$2::text,$3::text,$4::text)::text
 AND COALESCE((SELECT value::int FROM urdr_meta WHERE key='partition_buckets'),0)=$5 FROM urdr_meta WHERE key='partition_cell'`, directory, p.domain, p.typ, name, p.buckets).Scan(&same)
		if err == nil {
			if !same {
				return errors.New("database already belongs to another cell or bucket layout")
			}
			if p.buckets > 0 {
				return p.verifyMember(ctx, name, source)
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := p.lockForEnrollment(ctx, tx); err != nil {
			return err
		}
		if p.buckets > 0 {
			if err := p.installBuckets(ctx, tx, name, source); err != nil {
				return err
			}
		} else if err := p.installKeys(ctx, tx, name); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, fences); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO urdr_meta VALUES('partition_cell',json_build_array($1::text,$2::text,$3::text,$4::text)::text)`, directory, p.domain, p.typ, name)
		return err
	}); err != nil {
		return err
	}
	cell.cellReads.Store(true)
	return nil
}

// lockForEnrollment prevents writes from invalidating the initial checks
// before ownership triggers are installed.
func (p partitionDomain) lockForEnrollment(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `LOCK TABLE urdr_streams,urdr_snapshots,urdr_commands,urdr_deleted,urdr_unique,urdr_schedule,urdr_timers IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return err
	}
	var incompatible bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_unique) OR EXISTS(SELECT FROM urdr_schedule)
   OR EXISTS(SELECT FROM urdr_timers) OR EXISTS(SELECT FROM urdr_streams WHERE stream_type<>$1)
   OR EXISTS(SELECT FROM urdr_commands WHERE stream_type<>$1 OR second_type<>'')
   OR EXISTS(SELECT FROM urdr_deleted WHERE stream_type<>$1)`, p.typ).Scan(&incompatible); err != nil {
		return err
	}
	if incompatible {
		return errors.New("requires a dedicated stream type without unique claims, schedules, timers or two-stream outcomes")
	}
	return nil
}
