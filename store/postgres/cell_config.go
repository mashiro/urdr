package postgres

import (
	"context"
	"errors"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v3"
)

// OpenCell reads one YAML document with directory and cell.{name,endpoint,database}.
// It opens and migrates the directory and local store with default options.
// Use JoinCell for caller-owned pools or a custom shard count.
func OpenCell(ctx context.Context, domain, streamType string, config io.Reader) (*Cell, error) {
	var settings struct {
		Directory string
		Cell      struct{ Name, Endpoint, Database string }
	}
	decoder := yaml.NewDecoder(config)
	decoder.KnownFields(true)
	if decoder.Decode(&settings) != nil || decoder.Decode(new(any)) != io.EOF || settings.Directory == "" || settings.Cell.Database == "" {
		return nil, errors.New("postgres: expected a single YAML document with directory and cell.name, cell.endpoint, cell.database")
	}
	open := func(dsn string) (*Store, error) {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return nil, errors.New("postgres: invalid cell or directory connection settings")
		}
		s := New(pool)
		if err := s.Migrate(ctx, nil); err != nil {
			s.Close()
			return nil, err
		}
		return s, nil
	}
	dir, err := open(settings.Directory)
	if err != nil {
		return nil, err
	}
	local, err := open(settings.Cell.Database)
	if err != nil {
		dir.Close()
		return nil, err
	}
	c, err := JoinCell(ctx, dir, local, CellConfig{Domain: domain, StreamType: streamType, Name: settings.Cell.Name, Endpoint: settings.Cell.Endpoint})
	if err != nil {
		local.Close()
		dir.Close()
		return nil, err
	}
	c.ownsPools = true
	return c, nil
}

// Store returns this cell's local event store for urdr.New.
func (c *Cell) Store() *Store { return c.local }
