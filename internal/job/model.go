package job

import (
	"time"
)

type State string

const (
	StateQueued     State = "QUEUED"
	StateProcessing State = "PROCESSING"
	StateSuccess    State = "SUCCESS"
	StateFailed     State = "FAILED"
	StateExhausted  State = "EXHAUSTED"
)


type Job struct {
	ID      string `json:"job_id"`
	Payload []byte	`json:"payload"`

	State  State  `json:"state"`
	Result []byte `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`

	Attempts   int `json:"-"`
	MaxRetries int `json:"-"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time	`json:"updated_at"`
}

func NewJob(id string, payload []byte, maxRetries int) *Job{
	now := time.Now()

	return &Job{
		ID: id,
		Payload: payload,
		State: StateQueued,
		MaxRetries: maxRetries,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

func (job *Job) canTransition(to State) bool {
	switch job.State {
	case StateQueued:
		return to == StateProcessing
	case StateProcessing:
		return  to == StateSuccess || to == StateFailed
	case StateFailed:
		return  to == StateQueued
	case StateSuccess:
		return false
	}

	return false
}
