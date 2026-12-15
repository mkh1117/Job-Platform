package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/mkh1117/job-platform/internal/domain/outbox"
	"gorm.io/gorm"
)


type OutboxRepository struct{
	db *gorm.DB
}

func NewOutboxRepository(db *gorm.DB) *OutboxRepository{
	return &OutboxRepository{
		db: db,
	}
}

func (r *OutboxRepository) ClaimPending(ctx context.Context,limit int)([]outbox.Message,error){
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be greater than zero")
	}

	var messages []outbox.Message

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now()

		var rows []outbox.Message

		err := tx.Raw(`SELECT * FROM outbox_messages WHERE published_at IS NULL  AND processing_at IS NULL ORDER BY id ASC LIMIT ? FOR UPDATE SKIP LOCKED`, limit).Scan(&rows).Error

		if err != nil {
			return fmt.Errorf("find pending outbox messages: %w", err)
		}

		for _, message := range rows {
			result := tx.Table("outbox_messages").
				Where("id = ? AND published_at IS NULL AND processing_at IS NULL",message.ID,).
				Updates(map[string]interface{}{
					"processing_at": now,
					"attempts":      gorm.Expr("attempts + ?", 1),
				})

			if result.Error != nil {
				return fmt.Errorf("claim outbox message %d: %w",message.ID,result.Error,
				)
			}

			if result.RowsAffected != 1 {
				continue
			}

			message.ProcessingAt = &now
			message.Attempts++

			messages = append(messages, message)
		}

		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("claim pending outbox messages: %w", err)
	}

	return messages, nil
}

func (r *OutboxRepository) MarkPublished(ctx context.Context,id int64,) error {

	now := time.Now()

	result := r.db.WithContext(ctx).
		Table("outbox_messages").
		Where("id = ? AND published_at IS NULL",id,).
		Updates(map[string]interface{}{
			"published_at":  now,
			"processing_at": nil,
			"last_error":    nil,
		})

	if result.Error != nil {
		return fmt.Errorf("mark outbox message %d as published: %w",id,result.Error,)
	}

	if result.RowsAffected != 1 {
		return fmt.Errorf("outbox message %d was not marked as published",id,)
	}

	return nil
}

func (r *OutboxRepository) MarkFailed(ctx context.Context,id int64,errMessage string,) error {

	result := r.db.WithContext(ctx).
		Table("outbox_messages").
		Where("id = ? AND published_at IS NULL",id,).
		Updates(map[string]interface{}{
			"processing_at": nil,
			"last_error":    errMessage,
		})

	if result.Error != nil {
		return fmt.Errorf("mark outbox message %d as failed: %w",id,result.Error,)
	}

	if result.RowsAffected != 1 {
		return fmt.Errorf("outbox message %d was not marked as failed",id,)
	}

	return nil
}