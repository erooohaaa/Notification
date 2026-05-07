package messaging

import (
	"Notification/internal/domain"
	"Notification/internal/usecase"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	QueueName      = "payment.completed"
	ExchangeName   = ""
	DLQName        = "payment.completed.dlq"
	MaxRetries     = 3
	RetryHeaderKey = "x-retry-count"
)

type RabbitMQConsumer struct {
	conn *amqp.Connection
	ch   *amqp.Channel
	uc   *usecase.NotificationUseCase
}

func NewRabbitMQConsumer(url string, uc *usecase.NotificationUseCase) (*RabbitMQConsumer, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("amqp dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("amqp channel: %w", err)
	}

	_, err = ch.QueueDeclare(
		DLQName,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("declare DLQ: %w", err)
	}

	_, err = ch.QueueDeclare(
		QueueName,
		true,
		false,
		false,
		false,
		amqp.Table{
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": DLQName,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("declare queue: %w", err)
	}

	if err := ch.Qos(1, 0, false); err != nil {
		return nil, fmt.Errorf("set qos: %w", err)
	}

	return &RabbitMQConsumer{conn: conn, ch: ch, uc: uc}, nil
}

func (c *RabbitMQConsumer) Run(ctx context.Context) error {

	deliveries, err := c.ch.ConsumeWithContext(
		ctx,
		QueueName,
		"notification-consumer",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	log.Printf("[Notification] Consumer started. Listening on queue=%s", QueueName)

	for {
		select {
		case <-ctx.Done():
			log.Println("[Notification] Context cancelled — shutting down consumer gracefully.")
			return nil

		case d, ok := <-deliveries:
			if !ok {
				log.Println("[Notification] Delivery channel closed.")
				return nil
			}
			c.handleDelivery(d)
		}
	}
}

func (c *RabbitMQConsumer) handleDelivery(d amqp.Delivery) {
	var event domain.PaymentEvent
	if err := json.Unmarshal(d.Body, &event); err != nil {
		log.Printf("[Notification] Failed to unmarshal message: %v. Sending to DLQ.", err)

		_ = d.Nack(false, false)
		return
	}

	sent, err := c.uc.Handle(event)
	if err != nil {

		retries := getRetryCount(d)
		log.Printf("[Notification] Processing error (attempt %d/%d): %v", retries+1, MaxRetries, err)

		if retries >= MaxRetries-1 {
			log.Printf("[Notification] Max retries reached for message_id=%s. Moving to DLQ.", event.MessageID)

			_ = d.Nack(false, false)
		} else {

			time.Sleep(500 * time.Millisecond)
			_ = d.Nack(false, true)
		}
		return
	}

	if !sent {

		log.Printf("[Notification] Duplicate message_id=%s acknowledged and discarded.", event.MessageID)
	}

	if err := d.Ack(false); err != nil {
		log.Printf("[Notification] Failed to ACK message: %v", err)
	}
}

func (c *RabbitMQConsumer) Close() {
	if c.ch != nil {
		c.ch.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
	log.Println("[Notification] RabbitMQ connection closed.")
}
func getRetryCount(d amqp.Delivery) int64 {
	if d.Headers == nil {
		return 0
	}
	if v, ok := d.Headers[RetryHeaderKey]; ok {
		if count, ok := v.(int64); ok {
			return count
		}
	}
	return 0
}
