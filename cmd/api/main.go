package main

import (
	"log"

	"github.com/mkh1117/job-platform/internal/config"
	"github.com/mkh1117/job-platform/internal/database"
	httpHandler "github.com/mkh1117/job-platform/internal/handler/http"
	"github.com/mkh1117/job-platform/internal/rabbitmq"
	"github.com/mkh1117/job-platform/internal/repository/postgres"
	"github.com/mkh1117/job-platform/internal/router"
	"github.com/mkh1117/job-platform/internal/service"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	// PostgreSQL
	db, err := database.NewPostgres(cfg.DB)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Database connected successfully!")

	//RabbitMQ

	rabbitClient , err := rabbitmq.NewClient(cfg.RabbitMQ.Host,cfg.RabbitMQ.Port,cfg.RabbitMQ.User,cfg.RabbitMQ.Password,cfg.RabbitMQ.VHost,)
	if err != nil {
		log.Fatal(err)
	}

	if err := rabbitClient.Setup(); err != nil {
		log.Fatal(err)
	}

	log.Println("RabbitMQ connected successfully!")

	// Publisher
	publisher := rabbitmq.NewPublisher(
		rabbitClient.Connection(),
	)

	// Repository
	jobRepo := postgres.NewJobRepository(db)

	// Service
	jobService := service.NewJobService(jobRepo,publisher)

	// HTTP Handler
	jobHandler := httpHandler.NewJobHandler(jobService)

	// Router
	r := router.Setup(jobHandler)

	// Start HTTP Server
	log.Printf("API server running on port %s", cfg.App.Port)

	if err := r.Run(":" + cfg.App.Port); err != nil {
		log.Fatal(err)
	}
}