package service

import(
	"context"
	"encoding/json"
	"fmt"

	"github.com/mkh1117/job-platform/internal/domain/job"
	"github.com/mkh1117/job-platform/internal/repository"
)

type JobService struct{
	repo repository.JobRepository
}

func NewJobService (repo repository.JobRepository) *JobService{
	return &JobService{
		repo: repo,
	}
}

type CreateJobInput struct {
	Type        string
	Payload     json.RawMessage
	Priority    int
	MaxAttempts int
}

func (s *JobService) Create(ctx context.Context,input CreateJobInput) (*job.Job,error){
	
	if input.Type == ""{
		return nil, fmt.Errorf("job type is required")
	}

	if len(input.Payload) == 0 {
		return nil, fmt.Errorf("job payload is required")
	}

	maxAttempts := input.MaxAttempts

	if maxAttempts <=0 {
		maxAttempts = 3
	}

	newJob := &job.Job{
		Type: input.Type,
		Payload: input.Payload,
		Status: job.StatusPending,
		Priority: input.Priority,
		MaxAttempts: input.MaxAttempts,
	}

	if err := s.repo.Create(ctx,newJob); err != nil {
		return nil, err
	}
		return newJob,nil
}

func (s *JobService) GetByID(ctx context.Context,id int64,) (* job.Job , error){
	return s.repo.FindByID(ctx, id)
}

func (s *JobService) List(ctx context.Context,limit, offset int,) ([]job.Job, error) {
	if limit <= 0 {
		limit = 20
	}

	if limit > 100 {
		limit = 100
	}

	if offset < 0 {
		offset = 0
	}

	return s.repo.List(ctx, limit, offset)
}