package repository

import (
	"context"
	"time"

	"github.com/mkh1117/job-platform/internal/domain/job"
)

type JobRepository interface{
	Create(ctx context.Context, j *job.Job) error

	FindByID(ctx context.Context, id int64) (*job.Job, error)

	List(ctx context.Context, limit, offset int) ([]job.Job, error)

	Update(ctx context.Context, j *job.Job) error

	UpdateStatus(ctx context.Context,id int64, status job.Status) error

	IncrementAttempts(ctx context.Context,id int64) error

	AtomicClaim(ctx context.Context, id int64 , workerID string, leaseDuration time.Duration) (*job.Job,bool,error)

	RenewLease(ctx context.Context,id int64,workerID string,leaseToken string,leaseDuration time.Duration,) (bool, error)

	Complete(ctx context.Context,id int64,workerID string,leaseToken string,) (bool, error)

	Fail(ctx context.Context,id int64,workerID string,leaseToken string,errMessage string,) (bool, error)

	RecoverExpiredJobs(ctx context.Context,limit int,) ([]job.Job,error)

}