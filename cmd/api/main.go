package main

import (
	"log"
	"os"

	"github.com/gin-gonic/gin"

	"github.com/example/data-import-service/internal/api"
	"github.com/example/data-import-service/internal/queue"
	"github.com/example/data-import-service/internal/storage"
)

func main() {
	s3Endpoint := getEnv("S3_ENDPOINT", "localhost:9002")
	s3AccessKey := getEnv("S3_ACCESS_KEY", "minioadmin")
	s3SecretKey := getEnv("S3_SECRET_KEY", "minioadmin")
	s3Bucket := getEnv("S3_BUCKET", "imports")
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://admin:admin@localhost:5673/")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6380")

	s3, err := storage.NewS3Storage(s3Endpoint, s3AccessKey, s3SecretKey, s3Bucket)
	if err != nil {
		log.Fatal("Failed to connect to S3:", err)
	}

	rmq, err := queue.NewRabbitMQ(rabbitURL)
	if err != nil {
		log.Fatal("Failed to connect to RabbitMQ:", err)
	}
	defer rmq.Close()

	jobStore := queue.NewJobStore(redisAddr)

	r := gin.Default()

	handler := api.NewHandler(s3, rmq, jobStore)
	handler.SetupRoutes(r)

	r.GET("/health", func(c *gin.Context) {
		c.String(200, "OK")
	})

	r.Run(":8080")
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}
