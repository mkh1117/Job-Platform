package repository

import (
	"context"

	"github.com/mkh1117/job-platform/internal/domain/outbox"
)


type OutboxRepository interface{
	ClaimPending(ctx context.Context,limit int,) ([]outbox.Message, error)

	MarkPublished(ctx context.Context,id int64,) error

	MarkFailed(ctx context.Context,id int64,errMessage string,) error
}