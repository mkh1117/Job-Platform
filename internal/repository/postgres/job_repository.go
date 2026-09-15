package postgres

import (
	"context"
	"errors"
	"fmt"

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