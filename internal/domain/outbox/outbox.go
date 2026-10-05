package outbox


import(
	"time"
)


type Message struct{
	ID           int64      `json:"id"`
	JobID        int64      `json:"job_id"`
	EventType    string     `json:"event_type"`
	CreatedAt    time.Time  `json:"created_at"`
	PublishedAt  *time.Time `json:"published_at"`
	ProcessingAt *time.Time `json:"processing_at"`
	Attempts     int        `json:"attempts"`
	LastError    *string    `json:"last_error"`
}