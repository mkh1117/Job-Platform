package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mkh1117/job-platform/internal/domain/job"
)

type Publisher struct {
	conn *amqp.Connection
}

func NewPublisher(conn *amqp.Connection) *Publisher {
	return &Publisher{
		conn: conn,
	}
}

func (p *Publisher) PublishJob(ctx context.Context,jobID int64) error {
	
	ch, err := p.conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open rabbitmq channel: %w", err)
	}
	defer ch.Close()

	if err := ch.Confirm(false); err != nil {
        return fmt.Errorf("failed to enable publisher confirms: %w", err)
    }

    confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))


	message := job.Message{
		JobID: jobID,
	}

	body, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal job message: %w", err)
	}

	err = ch.PublishWithContext(
		ctx,
		"job.exchange",
		"job",
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			DeliveryMode: amqp.Persistent,
			Body:        body,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to publish job: %w", err)
	}

	select {
    case <-ctx.Done():
        return ctx.Err()

    case confirmation, ok := <-confirms:
        if !ok {
            return fmt.Errorf("publisher confirmation channel closed")
        }

        if !confirmation.Ack {
            return fmt.Errorf("rabbitmq negatively acknowledged job %d", jobID)
        }

	return nil
	}
}