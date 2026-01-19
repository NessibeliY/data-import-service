package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/example/data-import-service/internal/models"
	"github.com/example/data-import-service/internal/queue"
	"github.com/example/data-import-service/internal/storage"
	"github.com/example/data-import-service/internal/worker"
)

func main() {
	s3Endpoint := getEnv("S3_ENDPOINT", "localhost:9002")
	s3AccessKey := getEnv("S3_ACCESS_KEY", "minioadmin")
	s3SecretKey := getEnv("S3_SECRET_KEY", "minioadmin")
	s3Bucket := getEnv("S3_BUCKET", "imports")
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://admin:admin@localhost:5673/")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6380")
	postgresURL := getEnv("POSTGRES_URL", "postgres://user:pass@localhost:5433/imports")

	s3, err := storage.NewS3Storage(s3Endpoint, s3AccessKey, s3SecretKey, s3Bucket)
	if err != nil {
		log.Fatal("S3 connection failed:", err)
	}

	db, err := storage.NewPostgresStorage(postgresURL)
	if err != nil {
		log.Fatal("PostgreSQL connection failed:", err)
	}
	defer db.Close()

	rmq, err := queue.NewRabbitMQ(rabbitURL)
	if err != nil {
		log.Fatal("RabbitMQ connection failed:", err)
	}
	defer rmq.Close()

	jobStore := queue.NewJobStore(redisAddr)
	processor := worker.NewProcessor(s3, db, jobStore)

	msgs, err := rmq.Consume()
	if err != nil {
		log.Fatal("Failed to consume:", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down...")
		cancel()
	}()

	log.Println("Worker started, waiting for tasks...")

	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-msgs:
			var task models.ImportTask
			if err := json.Unmarshal(msg.Body, &task); err != nil {
				log.Printf("Invalid message: %v", err)
				msg.Nack(false, false)
				continue
			}

			log.Printf("Processing job: %s", task.JobID)

			if err := processor.Process(ctx, task); err != nil {
				log.Printf("Job %s failed: %v", task.JobID, err)
				msg.Nack(false, true) // requeue for retry
				continue
			}

			log.Printf("Job %s completed", task.JobID)
			msg.Ack(false)
		}
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}
