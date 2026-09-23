package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mkh1117/job-platform/internal/domain/job"
	"github.com/mkh1117/job-platform/internal/repository"
)


type Worker struct{
	conn *amqp.Connection
	repo repository.JobRepository
	registry *Registry
}

func NewWorker(conn *amqp.Connection,repo repository.JobRepository,registry *Registry) *Worker{
	return &Worker{
		conn: conn,
		repo: repo,
		registry: registry,
	}
}

func (w *Worker) Start(ctx context.Context) error{

	ch , err := w.conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open worker channel: %w", err)
	}
	defer ch.Close()

	if err := ch.Qos(3, 0, false); err != nil {
		return fmt.Errorf(
			"failed to set worker prefetch: %w",
			err,
		)
	}

	msgs , err := ch.Consume("job.queue","",false,false,false,false,nil)

	if err != nil {
		return fmt.Errorf("failed to consume jobs: %w", err)
	}

	log.Println("Worker started. Waiting for jobs...")
	var wg sync.WaitGroup

	for {
		select {
		case <-ctx.Done():
			log.Println("Worker shutting down...")

			wg.Wait()
			return nil	

		case msg, ok := <-msgs:
		if !ok {
			return fmt.Errorf(
				"rabbitmq consumer channel closed",
			)
		}

		go func(msg amqp.Delivery) {
		if err := w.process(ctx, msg); err != nil {

			log.Printf("failed to process job: %v",err,)

			if nackErr := msg.Nack(false, false); nackErr != nil {
				log.Printf("failed to nack message: %v",nackErr,)
			}
			return
		}

		if err := msg.Ack(false); err != nil {
			log.Printf(
				"failed to ack message: %v",
				err,
			)
		}
		}(msg)
			
		}
		
	}

}


func (w *Worker) process(ctx context.Context, msg amqp.Delivery) error{

	var message job.Message

	if err := json.Unmarshal(msg.Body, &message); err != nil {
		return fmt.Errorf("invalid job message: %w", err)
	}

	log.Printf("Received job ID=%d", message.JobID)

	currentJob, claimed, err := w.repo.AtomicClaim(ctx,message.JobID)

	if err != nil {
	    return err
	}

	if !claimed {
	    log.Printf(
	        "Skipping job ID=%d: job is already claimed, not pending, or max attempts reached",
	        message.JobID,
	    )
	    return nil
	}

	handler, err := w.registry.Get(currentJob.Type)
	if err != nil {
		return w.failJob(ctx,currentJob,err)
	}

	log.Printf(
		"Executing job ID=%d type=%s attempt=%d",
		currentJob.ID,
		currentJob.Type,
		currentJob.Attempts,
	)

	if err := handler.Handle(currentJob.Payload); err != nil {
		return w.failJob(ctx,currentJob,err)
	}

	now := time.Now()

	currentJob.Status = job.StatusCompleted
	currentJob.CompletedAt = &now

	if err := w.repo.Update(ctx, currentJob); err != nil {
		return err
	}
	log.Printf(
		"Job ID=%d completed successfully",
		currentJob.ID,
	)

	return nil

}

func (w *Worker) failJob(ctx context.Context,currentJob *job.Job,handlerErr error,) error {

	errMessage := handlerErr.Error()
	now := time.Now()

	currentJob.Error = &errMessage
	currentJob.Status = job.StatusFailed
	currentJob.FailedAt = &now

	if err := w.repo.Update(ctx, currentJob); err != nil {
		return fmt.Errorf(
			"failed to update failed job: %w",
			err,
		)
	}

	log.Printf(
		"Job ID=%d failed: %s",
		currentJob.ID,
		handlerErr,
	)

	return nil
}