package main

import (
	"context"
	"log"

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

	log.Println("RabbitMQ connected successfully!")

	jobRepo := postgres.NewJobRepository(db)

	registry := worker.NewRegistry()

	registry.Register(
		example.NewHandler(),
	)

	workerID := uuid.NewString()

	w := worker.NewWorker(
		rabbitClient.Connection(),
		jobRepo,
		registry,
		workerID,
	)

	if err := w.Start(context.Background()); err != nil {
		log.Fatal(err)
	}



}