// Where the sign-ins are kept, in PostgreSQL. To keep them somewhere else, write the five functions of server.Store for it and give that in main.go.

package main

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// postgres keeps values and claims in one table. What it gets is encrypted already. The times are those of the database, which all processes share.
type postgres struct{ *pgxpool.Pool }

func openPostgres(ctx context.Context, address string) (*postgres, error) {
	pool, err := pgxpool.New(ctx, address)
	if err != nil {
		return nil, err
	}
	// The lock is for processes that start at the same time.
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('traderspost_server'))`)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS traderspost_server (key text PRIMARY KEY, value bytea, holder text, ends timestamptz NOT NULL);
			CREATE INDEX IF NOT EXISTS traderspost_server_ends ON traderspost_server (ends)`)

		return err
	})
	if err != nil {
		pool.Close()

		return nil, err
	}

	return &postgres{pool}, nil
}

func (p *postgres) Get(ctx context.Context, key string) ([]byte, error) {
	var value []byte
	err := p.QueryRow(ctx, `SELECT value FROM traderspost_server WHERE key = $1 AND ends > now()`, key).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	return value, err
}

func (p *postgres) Put(ctx context.Context, key string, value []byte, ends time.Time) error {
	if _, err := p.Exec(ctx, `DELETE FROM traderspost_server WHERE ends < now() - interval '1 minute'`); err != nil {
		return err
	}
	_, err := p.Exec(ctx, `
		INSERT INTO traderspost_server (key, value, ends) VALUES ($1, $2, $3)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, ends = EXCLUDED.ends`, key, value, ends)

	return err
}

func (p *postgres) Delete(ctx context.Context, key string) (bool, error) {
	var was bool
	err := p.QueryRow(ctx, `DELETE FROM traderspost_server WHERE key = $1 RETURNING ends > now()`, key).Scan(&was)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	return was, err
}

func (p *postgres) Keys(ctx context.Context, prefix string) ([]string, error) {
	rows, err := p.Query(ctx, `SELECT key FROM traderspost_server WHERE starts_with(key, $1) AND ends > now()`, prefix)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Claim is one statement, so that two processes cannot both get the key.
func (p *postgres) Claim(ctx context.Context, key, holder string, lasts time.Duration) (bool, error) {
	done, err := p.Exec(ctx, `
		INSERT INTO traderspost_server AS held (key, holder, ends) VALUES ('claim ' || $1::text, $2, now() + $3::interval)
		ON CONFLICT (key) DO UPDATE SET holder = EXCLUDED.holder, ends = EXCLUDED.ends
		WHERE held.holder = EXCLUDED.holder OR held.ends <= now()`, key, holder, lasts)

	return err == nil && done.RowsAffected() == 1, err
}
