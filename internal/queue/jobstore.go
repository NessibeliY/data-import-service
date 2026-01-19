package queue

import (
	"context"
	"encoding/json"
	"time"

	"github.com/example/data-import-service/internal/models"
	"github.com/redis/go-redis/v9"
)

const jobPrefix = "job:"

// JobStore - хранение статусов задач в Redis
type JobStore struct {
	client *redis.Client
}

func NewJobStore(addr string) *JobStore {
	return &JobStore{
		client: redis.NewClient(&redis.Options{Addr: addr}),
	}
}

func (s *JobStore) CreateJob(ctx context.Context, jobID, filePath string) error {
	job := &models.Job{
		ID:        jobID,
		Status:    models.JobStatusPending,
		FilePath:  filePath,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	return s.save(ctx, job)
}

func (s *JobStore) GetJob(ctx context.Context, jobID string) (*models.Job, error) {
	data, err := s.client.Get(ctx, jobPrefix+jobID).Result()
	if err != nil {
		return nil, err
	}
	var job models.Job
	json.Unmarshal([]byte(data), &job)
	return &job, nil
}

func (s *JobStore) UpdateStatus(ctx context.Context, jobID string, status models.JobStatus) error {
	job, err := s.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	job.Status = status
	job.UpdatedAt = time.Now()
	return s.save(ctx, job)
}

func (s *JobStore) UpdateProgress(ctx context.Context, jobID string, processed, total int) error {
	job, _ := s.GetJob(ctx, jobID)
	if job == nil {
		return nil
	}
	job.Processed = processed
	job.Total = total
	if total > 0 {
		job.Progress = (processed * 100) / total
	}
	job.UpdatedAt = time.Now()
	return s.save(ctx, job)
}

func (s *JobStore) SetCompleted(ctx context.Context, jobID string, processed, total int) error {
	job, _ := s.GetJob(ctx, jobID)
	if job == nil {
		return nil
	}
	job.Status = models.JobStatusCompleted
	job.Processed = processed
	job.Total = total
	job.Progress = 100
	job.UpdatedAt = time.Now()
	return s.save(ctx, job)
}

func (s *JobStore) SetFailed(ctx context.Context, jobID string, errMsg string) error {
	job, _ := s.GetJob(ctx, jobID)
	if job == nil {
		return nil
	}
	job.Status = models.JobStatusFailed
	job.Errors = append(job.Errors, errMsg)
	job.UpdatedAt = time.Now()
	return s.save(ctx, job)
}

func (s *JobStore) save(ctx context.Context, job *models.Job) error {
	data, _ := json.Marshal(job)
	return s.client.Set(ctx, jobPrefix+job.ID, data, 24*time.Hour).Err()
}