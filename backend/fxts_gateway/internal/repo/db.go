// Package repo is the Postgres persistence layer. It speaks rows and errors,
// never HTTP or business rules.
package repo

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// schemaSQL is the DDL applied at startup. It is idempotent, so restarting
// against an existing database is a no-op.
//
//go:embed schema.sql
var schemaSQL string

// DB holds the connection pool shared by every store.
type DB struct {
	Pool *pgxpool.Pool
}

// Open connects the pool and proves the database is reachable before serving.
func Open(ctx context.Context, dsn string, maxConns int) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("repo: invalid DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("repo: cannot connect to the database: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("repo: cannot reach the database: %w", err)
	}
	return &DB{Pool: pool}, nil
}

// ApplySchema runs the embedded DDL.
func (d *DB) ApplySchema(ctx context.Context) error {
	if _, err := d.Pool.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("repo: cannot apply schema.sql: %w", err)
	}
	return nil
}

func (d *DB) Close() {
	d.Pool.Close()
}

// ErrNoUser is returned when a row lookup or update finds nothing.
var ErrNoUser = errors.New("repo: no such user")

// Duplicate-key errors, named by the constraint in schema.sql.
var (
	ErrDuplicateUsername = errors.New("repo: username already taken")
	ErrDuplicateEmail    = errors.New("repo: email already taken")
)
