package service

import (
	"context"
	"fmt"
	"job_system/internal/job"
	"job_system/internal/queue"
	"log"

	"github.com/google/uuid"
)

type JobService struct{
	store job.Store
	queue *queue.Queue
}

type SubmitJobResponse struct{
	JobID string `json:"job_id"`
	State string `json:"state"`
}

type GetJobResponse struct{
	JobID string `json:"job_id"`
	State string `json:"state"`
}

type MetricsResponse struct{
	Queued int `json:"queued"`
	Processing int `json:"processing"`
	Success int `json:"success"`
	Failed int `json:"failed"`
	Exhausted int `json:"exhausted"`
}

func NewJobService(store job.Store, queue *queue.Queue) *JobService {
	return &JobService{
		store: store,
		queue: queue,
	}
}

func (js *JobService) SubmitJob(ctx context.Context, payload []byte) (*SubmitJobResponse, error) {
	jobID := uuid.New().String()

	newJob := job.NewJob(jobID, payload, 3)

	if err := js.store.Create(ctx, newJob); err != nil{
		return nil, fmt.Errorf("error while creating job: %v", err)
	}

	if err := js.queue.Enqueue(jobID); err != nil{
		log.Printf("error while pushing job to queue: %v", err)
		
		if err := js.store.UpdateState(ctx, jobID, job.StateFailed); err != nil{
			return nil, fmt.Errorf("failed to update job state to failed: %v", err)
		}
		
		return nil, err
	}

	
	return &SubmitJobResponse{
		JobID: jobID,
		State: string(job.StateQueued),
	}, nil

}

func (js *JobService) GetJob(ctx context.Context, id string) (*GetJobResponse, error) {
	job, err := js.store.Get(ctx, id)

	if err != nil{
		return nil, fmt.Errorf("error while fetching job id %s %v", id, err)
	}

	return &GetJobResponse{
		JobID: job.ID,
		State: string(job.State),
	}, nil
}

func (js *JobService) GetJobMetrics(ctx context.Context,) (*MetricsResponse, error) {
	jobs, err := js.store.List(ctx)

	if err != nil{
		return nil, fmt.Errorf("error while fetching jobs: %v", err)
	}

	metrics := &MetricsResponse{}

	for _, val := range jobs{
		switch val.State {
		case job.StateQueued:
			metrics.Queued++
		case job.StateProcessing:
			metrics.Processing++
		case job.StateSuccess:
			metrics.Success++
		case job.StateFailed:
			metrics.Failed++
		case job.StateExhausted:
			metrics.Exhausted++
		}
	}

	return metrics, nil
}