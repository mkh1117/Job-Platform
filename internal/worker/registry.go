package worker

import (
	"fmt"
	"sync"

)

type JobHandler interface {
	Type() string
	Handle(payload []byte) error
}

type Registry struct {
	mu       sync.RWMutex
	handlers map[string]JobHandler
}

func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]JobHandler),
	}
}

func (r *Registry) Register(handler JobHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.handlers[handler.Type()] = handler
}

func (r *Registry) Get(jobType string) (JobHandler, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	handler, exists := r.handlers[jobType]
	if !exists {
		return nil, fmt.Errorf("handler not found for job type: %s", jobType)
	}

	return handler, nil
}