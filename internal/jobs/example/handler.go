package example

import (
	"encoding/json"
	"fmt"
	"log"
	"time"
)

type Handler struct{}

func NewHandler() *Handler {
	return &Handler{}
}

func (h *Handler) Type() string {
	return "example"
}

type Payload struct {
	Message string `json:"message"`
	Fail    bool   `json:"fail"`
	Delay   int    `json:"delay"`
}

func (h *Handler) Handle(payload []byte) error {
	var data Payload

	if err := json.Unmarshal(payload, &data); err != nil {
		return fmt.Errorf("invalid example payload: %w", err)
	}

	log.Printf(
		"ExampleHandler started: message=%s delay=%ds",
		data.Message,
		data.Delay,
	)

	if data.Delay > 0 {
		time.Sleep(time.Duration(data.Delay) * time.Second)
	}

	if data.Fail {
		return fmt.Errorf("example job failed intentionally")
	}

	log.Printf(
		"ExampleHandler finished: message=%s",
		data.Message,
	)

	return nil
}