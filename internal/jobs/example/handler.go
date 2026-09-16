package example

import (
	"log"
)

type Handler struct {}

func NewHandler() *Handler{
	return &Handler{}
}

func (h *Handler) Type() string {
	return "example"
}

func (h *Handler) Handle(payload []byte) error {
	log.Printf("Executing example job with payload: %s", payload)

	return nil
}