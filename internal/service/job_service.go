package service

import (
	"context"
	"encoding/json"
	"fmt"


	"github.com/mkh1117/job-platform/internal/domain/job"
	"github.com/mkh1117/job-platform/internal/repository"
	"github.com/mkh1117/job-platform/internal/rabbitmq"
)

type JobService struct{
	repo repository.JobRepository
	publisher *rabbitmq.Publisher
}

func NewJobService (repo repository.JobRepository, publisher *rabbitmq.Publisher) *JobService{
	return &JobService{
		repo: repo,
		publisher: publisher,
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
		MaxAttempts: maxAttempts,
	}

	if err := s.repo.Create(ctx,newJob); err != nil {
		return nil, err
	}

	if err := s.publisher.PublishJob(ctx,newJob.ID); err != nil{
		return nil , err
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


func (s *JobService) Retry(ctx context.Context,id int64,) (*job.Job, error) {

	currentJob, err := s.repo.FindByID(ctx,id)

	if err != nil {
		return nil, err
	}

	if currentJob.Status != job.StatusFailed {
		return nil, fmt.Errorf("job has reached maximum attempts",)
	}

	if err := s.repo.UpdateStatus(ctx,id,job.StatusPending); err != nil{
		return nil, err 
	}

	currentJob.Status = job.StatusPending
	currentJob.Error = nil

	if err := s.publisher.PublishJob(ctx,id); err != nil {
		return nil,fmt.Errorf("failed to publish retry job: %w",err)
	}

	return currentJob,nil
}