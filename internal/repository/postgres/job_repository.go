package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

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


func (r *JobRepository) AtomicClaim(ctx context.Context, id int64) (*job.Job,bool,error){

	now := time.Now()

	result := r.db.WithContext(ctx).Table("jobs").Where("id = ? AND status = ? AND attempts < max_attempts", id, job.StatusPending).
	Updates(map[string]interface{}{
		"status":job.StatusProcessing,
        "attempts":   gorm.Expr("attempts + ?", 1),
        "started_at": now,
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