package models

import "time"

type JobStatus string

const (
	JobStatusPending    JobStatus = "pending"
	JobStatusProcessing JobStatus = "processing"
	JobStatusCompleted  JobStatus = "completed"
	JobStatusFailed     JobStatus = "failed"
)

type Job struct {
	ID        string    `json:"id"`
	Status    JobStatus `json:"status"`
	FilePath  string    `json:"file_path"`
	Progress  int       `json:"progress"`
	Total     int       `json:"total"`
	Processed int       `json:"processed"`
	Errors    []string  `json:"errors,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type ImportTask struct {
	JobID    string `json:"job_id"`
	FilePath string `json:"file_path"`
}
