package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/google/uuid"
	"github.com/mkh1117/job-platform/internal/domain/job"
)


type JobRepository struct{
	db *gorm.DB
}


func NewJobRepository(db *gorm.DB) *JobRepository{
	return &JobRepository{
		db:db,
	}
}


func (r *JobRepository) Create(ctx context.Context, j *job.Job,) error {

	if err := r.db.WithContext(ctx).Create(j).Error; err != nil {
		return fmt.Errorf("create job: %w", err)
	}

	return nil
}

func (r *JobRepository) FindByID(ctx context.Context,id int64,) (*job.Job, error) {

	var j job.Job

	err := r.db.WithContext(ctx).First(&j, id).Error

	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("job not found: %w", err)
		}

		return nil, fmt.Errorf("find job: %w", err)
	}

	return &j, nil
}


func (r *JobRepository) List(ctx context.Context,limit, offset int,) ([]job.Job, error) {
	var jobs []job.Job

	err := r.db.WithContext(ctx).Order("priority DESC").Order("created_at DESC").Limit(limit).Offset(offset).Find(&jobs).Error

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	return jobs, nil
}

func (r *JobRepository) Update(ctx context.Context,j *job.Job,) error {

	if err := r.db.WithContext(ctx).Save(j).Error; err != nil {
		return fmt.Errorf("update job: %w", err)
	}

	return nil
}

func (r *JobRepository) UpdateStatus(ctx context.Context,id int64,status job.Status) error{
	
	result := r.db.WithContext(ctx).Model(&job.Job{}).Where("id = ?",id).Update("status",status)

	if result.Error != nil {
		return fmt.Errorf("update job status: %w", result.Error)
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("job not found: %d", id)
	}

	return nil
}


func (r *JobRepository) IncrementAttempts(ctx context.Context,id int64) error{

	result := r.db.WithContext(ctx).Table("jobs").Where("id = ?", id).UpdateColumn("attempts" , gorm.Expr("attempts + ?",1))

	if result.Error != nil {
		return fmt.Errorf("increment job attempts: %w", result.Error)
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("job not found: %d", id)
	}

	return nil
}


func (r *JobRepository) AtomicClaim(ctx context.Context, id int64 ,workerID string, leaseDuration time.Duration) (*job.Job,bool,error){

	now := time.Now()
	leaseUntil := now.Add(leaseDuration)
	leaseToken := uuid.NewString()

	result := r.db.WithContext(ctx).Table("jobs").Where("id = ? AND status = ? AND attempts < max_attempts", id, job.StatusPending).
	Updates(map[string]interface{}{
		"status":job.StatusProcessing,
        "attempts":   gorm.Expr("attempts + ?", 1),
        "started_at": now,
		"lease_until":leaseUntil,
		"lease_token" : leaseToken,
		"worker_id": workerID,
        "updated_at": now,
	})

	if result.Error != nil {
        return nil, false, fmt.Errorf(
            "claim job: %w",
            result.Error,
        )
    }
	 if result.RowsAffected == 0 {
        return nil, false, nil
    }

    claimedJob, err := r.FindByID(ctx, id)
    if err != nil {
        return nil, false, fmt.Errorf(
            "get claimed job: %w",
            err,
        )
    }

    return claimedJob, true, nil
}

func (r *JobRepository) RenewLease(ctx context.Context,id int64,workerID string,leaseToken string,leaseDuration time.Duration,) (bool, error) {

    now := time.Now()
    leaseUntil := now.Add(leaseDuration)

    result := r.db.WithContext(ctx).
        Table("jobs").
        Where("id = ? AND status = ? AND worker_id = ? AND lease_token = ?",id,job.StatusProcessing,workerID,leaseToken).
        Updates(map[string]interface{}{
            "lease_until": leaseUntil,
            "updated_at":  now,
        })

    if result.Error != nil {
        return false, fmt.Errorf(
            "renew job lease: %w",
            result.Error,
        )
    }

    return result.RowsAffected == 1, nil
}

func (r *JobRepository) Complete(ctx context.Context,id int64,workerID string,leaseToken string,) (bool, error){

	now := time.Now()

	result := r.db.WithContext(ctx).Table("jobs").Where("id = ? AND status = ? AND worker_id = ? AND lease_token = ?",id,job.StatusProcessing,workerID,leaseToken).
	Updates(map[string]interface{}{
		"status" : job.StatusCompleted,
		"completed_at": now,
		"worker_id":    nil,
		"lease_token":  nil,
		"lease_until":  nil,
		"updated_at":   now,
	})

	if result.Error != nil {
		return false, fmt.Errorf(
			"complete job: %w",
			result.Error,
		)
	}

	return result.RowsAffected == 1, nil
}


func (r *JobRepository) Fail(ctx context.Context,id int64,workerID string,leaseToken string,errMessage string,) (bool, error){

	now := time.Now()

	result := r.db.WithContext(ctx).Table("jobs").Where("id = ? AND status = ? AND worker_id = ? AND lease_token = ?",id,job.StatusProcessing,workerID,leaseToken).
	Updates(map[string]interface{}{
		"status":      job.StatusFailed,
		"failed_at":   now,
		"error":       errMessage,
		"worker_id":   nil,
		"lease_token": nil,
		"lease_until": nil,
		"updated_at":  now,
	})

	if result.Error != nil {
		return false, fmt.Errorf(
			"fail job: %w",
			result.Error,
		)
	}
	return result.RowsAffected == 1, nil
}

func (r *JobRepository) RecoverExpiredJobs(ctx context.Context,limit int,) ([]job.Job,error){

	if limit <= 0 {
		return nil , fmt.Errorf("limit must be greater than zero")
	}

	var recoveredJobs []job.Job

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {

		now := time.Now()

		var jobs []job.Job

		err := tx.Raw("SELECT * FROM jobs WHERE status = ?  AND lease_until < ? ORDER BY lease_until ASC LIMIT ? FOR UPDATE SKIP LOCKED",job.StatusProcessing, now, limit).Scan(&jobs).Error

		if err != nil {
			return fmt.Errorf("find expired jobs: %w", err)
		}

		for _,j := range jobs {

			newStatus := job.StatusPending

			if j.Attempts >= j.MaxAttempts {
    		    newStatus = job.StatusFailed
    		}

			result := tx.Model(&job.Job{}).Where("id = ? AND status = ? AND lease_until < ?",j.ID,job.StatusProcessing,now,). Updates(map[string]interface{}{
                    "status":      newStatus,
                    "worker_id":   nil,
                    "lease_token": nil,
                    "lease_until": nil,
                    "started_at":  nil,
                    "updated_at":  now,
                })
			if result.Error != nil {
				return fmt.Errorf("recover job %d: %w",j.ID,result.Error,)
			}


			if result.RowsAffected != 1 {
                continue
            }

			outboxMessage := map[string]interface{}{
				"job_id":     j.ID,
                "event_type": "job.ready",
                "created_at": now,
			}

			if err := tx.Table("outbox_messages").Create(&outboxMessage).Error; err != nil{
				return fmt.Errorf("create outbox message for job %d: %w", j.ID, err,)	
			}

			j.Status = job.StatusPending
            j.WorkerID = nil
            j.LeaseToken = nil
            j.LeaseUntil = nil
            j.StartedAt = nil
            j.UpdatedAt = now

            recoveredJobs = append(recoveredJobs, j)
		}
		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("recover expired jobs: %w", err)
	}
	return recoveredJobs, nil
}