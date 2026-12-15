package worker

import (
	"context"
	"log"
	"time"

	"github.com/mkh1117/job-platform/internal/repository"
)

type JobPublisher interface {
	PublishJob(ctx context.Context,jobID int64) error
}

type Recovery struct {
	repo repository.JobRepository

	interval  time.Duration

    batchSize int

}


func NewRecovery(repo repository.JobRepository,interval  time.Duration,batchSize int) *Recovery{

	return &Recovery{

		repo: repo,


		interval: interval,

		batchSize: batchSize,
	}

}

func (r *Recovery) Run (ctx context.Context) {

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	log.Println("Job recovery started")
	
	r.recover(ctx)

	for {
		select {
		case <- ctx.Done():
			log.Println("Job recovery stopped")
            return
		case <- ticker.C:
			r.recover(ctx)
			
		}
	}
}


func (r *Recovery) recover (ctx context.Context) {

	jobs , err := r.repo.RecoverExpiredJobs(ctx,r.batchSize)

	if err != nil {
		log.Printf("failed to recover expired jobs: %v", err)
        return
	}

	if len(jobs) == 0{
		return
	}

	log.Printf("Recovered %d expired jobs", len(jobs))

}