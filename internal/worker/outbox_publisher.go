package worker

import (
	"context"
	"log"
	"time"

	"github.com/mkh1117/job-platform/internal/repository"
)




type OutboxPublisher struct {
	repo      repository.OutboxRepository
	publisher JobPublisher
	interval  time.Duration
	batchSize int
}

func NewOutboxPublisher(repo repository.OutboxRepository,publisher JobPublisher,interval time.Duration,batchSize int,) *OutboxPublisher {
	return &OutboxPublisher{
		repo:      repo,
		publisher: publisher,
		interval:  interval,
		batchSize: batchSize,
	}
}

func (p *OutboxPublisher)  Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	log.Println("Outbox publisher started")

	// Process existing messages immediately on startup.
	p.publish(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Println("Outbox publisher stopped")
			return

		case <-ticker.C:
			p.publish(ctx)
		}
	}
}

func (p *OutboxPublisher) publish(ctx context.Context) {
	messages, err := p.repo.ClaimPending(ctx, p.batchSize)
	if err != nil {
		log.Printf("failed to claim outbox messages: %v", err)
		return
	}

	if len(messages) == 0 {
		return
	}

	log.Printf("Claimed %d outbox messages", len(messages))

	for _, message := range messages {
		if err := p.publisher.PublishJob(ctx, message.JobID); err != nil {
			log.Printf(
				"failed to publish outbox message ID=%d jobID=%d: %v",
				message.ID,
				message.JobID,
				err,
			)

			if markErr := p.repo.MarkFailed(
				ctx,
				message.ID,
				err.Error(),
			); markErr != nil {
				log.Printf(
					"failed to mark outbox message ID=%d as failed: %v",
					message.ID,
					markErr,
				)
			}

			continue
		}

		if err := p.repo.MarkPublished(ctx, message.ID); err != nil {
			log.Printf(
				"failed to mark outbox message ID=%d as published: %v",
				message.ID,
				err,
			)

			continue
		}

		log.Printf(
			"Outbox message ID=%d published successfully for job ID=%d",
			message.ID,
			message.JobID,
		)
	}
}


