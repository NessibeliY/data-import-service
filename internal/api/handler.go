package api

import (
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/example/data-import-service/internal/models"
	"github.com/example/data-import-service/internal/queue"
	"github.com/example/data-import-service/internal/storage"
)

type Handler struct {
	s3       *storage.S3Storage
	rabbitmq *queue.RabbitMQ
	jobStore *queue.JobStore
}

func NewHandler(s3 *storage.S3Storage, rmq *queue.RabbitMQ, jobStore *queue.JobStore) *Handler {
	return &Handler{s3: s3, rabbitmq: rmq, jobStore: jobStore}
}

// Upload - загрузка файла (streaming, не буферизируем в память)
func (h *Handler) Upload(c *gin.Context) {
	// Ограничение размера (500 MB)
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 500<<20)

	file, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid file"})
		return
	}

	jobID := uuid.New().String()
	filePath := fmt.Sprintf("uploads/%s.xlsx", jobID)

	src, err := file.Open()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to open file"})
		return
	}
	defer src.Close()

	if err := h.s3.UploadStream(c.Request.Context(), filePath, src, file.Size); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to upload file"})
		return
	}

	h.jobStore.CreateJob(c.Request.Context(), jobID, filePath)

	task := models.ImportTask{JobID: jobID, FilePath: filePath}
	if err := h.rabbitmq.EnqueueTask(c.Request.Context(), task); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to enqueue task"})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"job_id":  jobID,
		"message": "File uploaded, processing started",
	})
}

// GetStatus - получение статуса задачи (polling endpoint)
func (h *Handler) GetStatus(c *gin.Context) {
	jobID := c.Param("jobID")

	job, err := h.jobStore.GetJob(c.Request.Context(), jobID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Job not found"})
		return
	}

	c.JSON(http.StatusOK, job)
}

func (h *Handler) SetupRoutes(r *gin.Engine) {
	r.POST("/upload", h.Upload)
	r.GET("/jobs/:jobID/status", h.GetStatus)
}
