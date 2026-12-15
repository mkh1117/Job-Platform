package main

import (
	"context"
	"log"
	"time"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/uuid"

	"github.com/mkh1117/job-platform/internal/config"
	"github.com/mkh1117/job-platform/internal/database"
	"github.com/mkh1117/job-platform/internal/jobs/example"
	"github.com/mkh1117/job-platform/internal/rabbitmq"
	"github.com/mkh1117/job-platform/internal/repository/postgres"
	"github.com/mkh1117/job-platform/internal/worker"
)

func main() {

	cfg, err := config.Load()

	if err != nil{
		log.Fatal(err)
	}

	db , err := database.NewPostgres(cfg.DB)

	if err != nil {
		log.Fatal(err)
	}

	log.Println("Database connected successfully!")

	rabbitClient , err := rabbitmq.NewClient(cfg.RabbitMQ.Host,cfg.RabbitMQ.Port,cfg.RabbitMQ.User,cfg.RabbitMQ.Password,cfg.RabbitMQ.VHost)

	if err != nil {
		log.Fatal(err)
	}

	if err := rabbitClient.Setup(); err != nil {
		log.Fatal(err)
	}

	publisher := rabbitmq.NewPublisher(
	    rabbitClient.Connection(),
	)


	log.Println("RabbitMQ connected successfully!")

	jobRepo := postgres.NewJobRepository(db)

	outboxRepo := postgres.NewOutboxRepository(db)

	registry := worker.NewRegistry()

	registry.Register(
		example.NewHandler(),
	)

	ctx, stop := signal.NotifyContext(
	    context.Background(),
	    os.Interrupt,
	    syscall.SIGTERM,
	)
	defer stop()

	workerID := uuid.NewString()

	w := worker.NewWorker(
		rabbitClient.Connection(),
		jobRepo,
		registry,
		workerID,
	)

	recovery := worker.NewRecovery(
	    jobRepo,
	    5*time.Second,
	    100,
	)
	
	outboxPublisher := worker.NewOutboxPublisher(
		outboxRepo,
		publisher,
		1*time.Second,
		100,
	)

	go recovery.Run(ctx)

	go outboxPublisher.Run(ctx)
	
	if err := w.Start(ctx); err != nil {
	    log.Printf("Worker stopped with error: %v", err)
	}



}