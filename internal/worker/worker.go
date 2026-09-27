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

	workerID string
}

const (
	leaseDuration     = 30 * time.Second
	heartbeatInterval = 10 * time.Second
)

func NewWorker(conn *amqp.Connection,repo repository.JobRepository,registry *Registry,workerID string) *Worker{
	return &Worker{
		conn: conn,
		repo: repo,
		registry: registry,
		workerID: workerID,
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

		wg.Add(1)

		go func(msg amqp.Delivery) {
			defer wg.Done()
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


func (w *Worker) process(ctx context.Context,msg amqp.Delivery,) error {

	var message job.Message

	if err := json.Unmarshal(msg.Body, &message); err != nil {
		return fmt.Errorf(
			"invalid job message: %w",
			err,
		)
	}

	log.Printf(
		"Received job ID=%d",
		message.JobID,
	)

	currentJob, claimed, err := w.repo.AtomicClaim(ctx,message.JobID,w.workerID,leaseDuration,)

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

	log.Printf(
		"Job ID=%d claimed by worker=%s lease_token=%s",
		currentJob.ID,
		w.workerID,
		*currentJob.LeaseToken,
	)

	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()

	lostLease := w.startHeartbeat(
		heartbeatCtx,
		currentJob,
	)

	handler, err := w.registry.Get(currentJob.Type)
	if err != nil {
		cancelHeartbeat()

		select {
		case <-lostLease:
			return fmt.Errorf(
				"job %d lost lease",
				currentJob.ID,
			)
		default:
		}

		return w.failJob(
			ctx,
			currentJob,
			err,
		)
	}

	log.Printf(
		"Executing job ID=%d type=%s attempt=%d",
		currentJob.ID,
		currentJob.Type,
		currentJob.Attempts,
	)

	if err := handler.Handle(currentJob.Payload); err != nil {
		cancelHeartbeat()

		select {
		case <-lostLease:
			return fmt.Errorf(
				"job %d lost lease during execution",
				currentJob.ID,
			)
		default:
		}

		return w.failJob(
			ctx,
			currentJob,
			err,
		)
	}

	cancelHeartbeat()

	select {
	case <-lostLease:
		return fmt.Errorf(
			"job %d lost lease during execution",
			currentJob.ID,
		)

	default:
	}

	completed, err := w.repo.Complete(ctx,currentJob.ID,w.workerID,*currentJob.LeaseToken,)

	if err != nil {
		return err
	}

	if !completed {
		return fmt.Errorf(
			"job %d could not be completed: worker no longer owns the job",
			currentJob.ID,
		)
	}

	log.Printf(
		"Job ID=%d completed successfully",
		currentJob.ID,
	)

	return nil
}

func (w *Worker) failJob(ctx context.Context,currentJob *job.Job,handlerErr error,) error {

	failed, err := w.repo.Fail(ctx,currentJob.ID,w.workerID,*currentJob.LeaseToken,handlerErr.Error(),)

	if err != nil {
		return fmt.Errorf(
			"failed to update failed job: %w",err,
		)
	}

	if !failed {
		return fmt.Errorf(
			"job %d could not be marked as failed: worker no longer owns the job",
			currentJob.ID,
		)
	}

	log.Printf(
		"Job ID=%d failed: %s",
		currentJob.ID,
		handlerErr,
	)

	return nil
}

func (w *Worker) startHeartbeat(ctx context.Context,currentJob *job.Job,) <-chan struct{} {

	lostLease := make(chan struct{})

	go func() {
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				owned, err := w.repo.RenewLease(
					ctx,
					currentJob.ID,
					w.workerID,
					*currentJob.LeaseToken,
					leaseDuration,
				)

				if err != nil {
					log.Printf(
						"failed to renew lease for job ID=%d: %v",
						currentJob.ID,
						err,
					)

					continue
				}

				if !owned {
					log.Printf(
						"Lease lost for job ID=%d",
						currentJob.ID,
					)

					close(lostLease)
					return
				}

				log.Printf(
					"Lease renewed for job ID=%d",
					currentJob.ID,
				)
			}
		}
	}()

	return lostLease
}