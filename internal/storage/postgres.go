package storage

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStorage struct {
	pool *pgxpool.Pool
}

func NewPostgresStorage(connString string) (*PostgresStorage, error) {
	pool, err := pgxpool.New(context.Background(), connString)
	if err != nil {
		return nil, err
	}
	return &PostgresStorage{pool: pool}, nil
}

// BulkInsert - пакетная вставка с дедупликацией (ON CONFLICT DO NOTHING)
func (p *PostgresStorage) BulkInsert(ctx context.Context, jobID string, records [][]string, hashes []string) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}

	batch := &pgx.Batch{}
	for i, record := range records {
		dataStr := strings.Join(record, "\t")
		batch.Queue(`
			INSERT INTO records (hash, job_id, row_content)
			VALUES ($1, $2, $3)
			ON CONFLICT (hash) DO NOTHING
		`, hashes[i], jobID, dataStr)
	}

	results := p.pool.SendBatch(ctx, batch)
	defer results.Close()

	inserted := 0
	for range records {
		tag, err := results.Exec()
		if err != nil {
			continue
		}
		inserted += int(tag.RowsAffected())
	}
	return inserted, nil
}

func (p *PostgresStorage) Close() {
	p.pool.Close()
}

/*
CREATE TABLE records (
    id BIGSERIAL PRIMARY KEY,
    hash CHAR(64) NOT NULL UNIQUE,
    job_id UUID NOT NULL,
    row_content TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);
*/