package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ResolveRoute returns a partition's current owner, assigning candidate only
// when the key is new. Use this store as routing.Directory; all routers for a
// domain must share the same directory database.
func (s *Store) ResolveRoute(ctx context.Context, domain, key, candidate string) (string, error) {
	if domain == "" || key == "" || candidate == "" {
		return "", errors.New("postgres: route domain, key and candidate are required")
	}
	var owner string
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO urdr_routes(domain,partition_key,cell) SELECT $1,$2,$3 WHERE NOT EXISTS(SELECT FROM urdr_domains WHERE domain=$1 AND discovery) ON CONFLICT(domain,partition_key) DO NOTHING`, domain, key, candidate); err != nil {
			return err
		}
		var phase string
		if err := tx.QueryRow(ctx, `SELECT cell,phase FROM urdr_routes WHERE domain=$1 AND partition_key=$2`, domain, key).Scan(&owner, &phase); err != nil {
			return err
		}
		if phase == "copied" || phase == "activating" {
			return ErrMoving
		}
		return nil
	})
	return owner, err
}
