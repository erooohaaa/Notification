package main

import (
	"Notification/internal/messaging"
	"Notification/internal/usecase"
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	rabbitmqURL := getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

	log.Println("[Notification] Starting Notification Service...")

	var consumer *messaging.RabbitMQConsumer
	var err error
	for i := 0; i < 15; i++ {
		notifUC := usecase.NewNotificationUseCase()
		consumer, err = messaging.NewRabbitMQConsumer(rabbitmqURL, notifUC)
		if err == nil {
			break
		}
		log.Printf("[Notification] RabbitMQ not ready, retrying in 3s... (%d/15): %v", i+1, err)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("[Notification] Failed to connect to RabbitMQ after retries: %v", err)
	}
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		sig := <-sigCh
		log.Printf("[Notification] Received signal %v — initiating graceful shutdown...", sig)
		cancel()
	}()

	if err := consumer.Run(ctx); err != nil {
		log.Fatalf("[Notification] Consumer error: %v", err)
	}

	log.Println("[Notification] Service shut down cleanly.")
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
