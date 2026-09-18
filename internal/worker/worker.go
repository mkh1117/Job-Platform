package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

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

	msgs , err := ch.Consume("job.queue","",false,false,false,false,nil)

	if err != nil {
		return fmt.Errorf("failed to consume jobs: %w", err)
	}

	log.Println("Worker started. Waiting for jobs...")

	for {
		select {
		case <-ctx.Done():
			return nil	

		case msg, ok := <-msgs:
			if !ok {
				return fmt.Errorf("rabbitmq consumer channel closed")
			}
			if err := w.process(ctx,msg); err != nil {
				log.Printf("failed to process job: %v", err)

				if nackErr := msg.Nack(false, false); nackErr != nil {
					log.Printf("failed to nack message: %v", nackErr)
				}
				continue
			}
			if err := msg.Ack(false); err != nil {
				log.Printf("failed to ack message: %v", err)
			}
			
		}
		
	}

}


func (w *Worker) process(ctx context.Context, msg amqp.Delivery) error{

	var message job.Message

	if err := json.Unmarshal(msg.Body, &message); err != nil {
		return fmt.Errorf("invalid job message: %w", err)
	}

	log.Printf("Received job ID=%d", message.JobID)

	currentJob, err := w.repo.FindByID(
		ctx,
		message.JobID,
	)
	if err != nil {
		return err
	}

	if currentJob.Status != job.StatusPending {
		log.Printf(
			"Skipping job ID=%d because status is %s",
			currentJob.ID,
			currentJob.Status,
		)

		return nil
	}

	if currentJob.Attempts >= currentJob.MaxAttempts {
		log.Printf(
			"Job ID=%d reached maximum attempts",
			currentJob.ID,
		)

		return nil
	}

	if err := w.repo.IncrementAttempts(ctx,currentJob.ID); err != nil {
		return err
	}

	currentJob.Attempts++

	if err := w.repo.UpdateStatus(ctx,currentJob.ID,job.StatusProcessing); err != nil {
		return err
	}

	handler, err := w.registry.Get(currentJob.Type)
	if err != nil {
		return w.failJob(ctx,currentJob,err)
	}

	log.Printf(
		"Executing job ID=%d type=%s attempt=%d",
		currentJob.ID,
		currentJob.Type,
		currentJob.Attempts+1,
	)

	if err := handler.Handle(currentJob.Payload); err != nil {
		return w.failJob(ctx,currentJob,err)
	}

	if err := w.repo.UpdateStatus(ctx,currentJob.ID,job.StatusCompleted); err != nil {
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

	currentJob.Error = &errMessage
	currentJob.Status = job.StatusFailed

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