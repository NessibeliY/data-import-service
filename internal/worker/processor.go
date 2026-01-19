package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/xuri/excelize/v2"

	"github.com/example/data-import-service/internal/models"
	"github.com/example/data-import-service/internal/queue"
	"github.com/example/data-import-service/internal/storage"
)

const batchSize = 1000 // обрабатываем по 1000 строк

type Processor struct {
	s3       *storage.S3Storage
	db       *storage.PostgresStorage
	jobStore *queue.JobStore
}

func NewProcessor(s3 *storage.S3Storage, db *storage.PostgresStorage, jobStore *queue.JobStore) *Processor {
	return &Processor{s3: s3, db: db, jobStore: jobStore}
}

func (p *Processor) Process(ctx context.Context, task models.ImportTask) error {
	p.jobStore.UpdateStatus(ctx, task.JobID, models.JobStatusProcessing)

	reader, err := p.s3.DownloadStream(ctx, task.FilePath)
	if err != nil {
		p.jobStore.SetFailed(ctx, task.JobID, err.Error())
		return err
	}
	defer reader.Close()

	tmpFile, err := os.CreateTemp("", "import-*.xlsx")
	if err != nil {
		return err
	}
	defer os.Remove(tmpFile.Name())
	defer tmpFile.Close()

	if _, err := io.Copy(tmpFile, reader); err != nil {
		return err
	}

	f, err := excelize.OpenFile(tmpFile.Name())
	if err != nil {
		p.jobStore.SetFailed(ctx, task.JobID, err.Error())
		return err
	}
	defer f.Close()

	sheetName := f.GetSheetName(0)
	rows, err := f.Rows(sheetName)
	if err != nil {
		return err
	}

	var batch [][]string
	var hashes []string
	processed := 0
	total := 0

	for rows.Next() {
		row, err := rows.Columns()
		if err != nil {
			continue
		}

		// Пропускаем заголовок
		if total == 0 {
			total++
			continue
		}

		if err := validateRow(row); err != nil {
			log.Printf("Row %d validation error: %v", total, err)
			total++
			continue
		}

		hash := hashRow(row)
		batch = append(batch, row)
		hashes = append(hashes, hash)
		total++

		if len(batch) >= batchSize {
			inserted, _ := p.db.BulkInsert(ctx, task.JobID, batch, hashes)
			processed += inserted

			p.jobStore.UpdateProgress(ctx, task.JobID, processed, total)

			batch = batch[:0]
			hashes = hashes[:0]
		}
	}

	if len(batch) > 0 {
		inserted, _ := p.db.BulkInsert(ctx, task.JobID, batch, hashes)
		processed += inserted
	}

	p.jobStore.SetCompleted(ctx, task.JobID, processed, total)

	p.s3.Delete(ctx, task.FilePath)

	return nil
}

func validateRow(row []string) error {
	// Примерная валидация - минимум 2 колонки
	if len(row) < 2 {
		return fmt.Errorf("insufficient columns")
	}
	// Добавьте бизнес-правила валидации
	return nil
}

func hashRow(row []string) string {
	data := strings.Join(row, "|")
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:])
}
