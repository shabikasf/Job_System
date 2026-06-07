package job

import (
	"context"
	"errors"
	"sync"
	"time"
)

type MemoryStore struct{
	mu sync.RWMutex
	jobs map[string]*Job
}

func NewMemoryStore() *MemoryStore{
	return &MemoryStore{
		jobs: make(map[string]*Job),
	}
}

func (s *MemoryStore) Create(ctx context.Context, job *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exist := s.jobs[job.ID]; exist{
		return errors.New("job already exist")
	}

	s.jobs[job.ID] = job

	return nil
}

func (s *MemoryStore) Get(ctx context.Context, id string) (*Job, error){
	s.mu.RLock()
	defer s.mu.RUnlock()

	if _, exist := s.jobs[id]; !exist{
		return nil, errors.New("job not found")
	}

	copy := *s.jobs[id]

	return &copy, nil
} 

// func (s *MemoryStore) Update(job *Job) error {
// 	s.mu.Lock()
// 	defer s.mu.Unlock()

// 	if _, exist := s.jobs[job.ID]; !exist{
// 		return errors.New("Job not found")
// 	}

// 	s.jobs[job.ID] = job

// 	return  nil
// }

func (s *MemoryStore) UpdateState(ctx context.Context, id string, newState State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if _, exist := s.jobs[id]; !exist{
		return errors.New("job not found")
	}

	job := s.jobs[id]

	if !job.canTransition(newState){
		return  errors.New("invalid transition")
	}

	job.State = newState
	job.UpdatedAt = time.Now()

	return nil

}

func (s *MemoryStore) UpdateAttempts(ctx context.Context, id string) error{
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exist := s.jobs[id]; !exist{
		return errors.New("job not found")
	}

	s.jobs[id].Attempts++
	
	return nil
}

func (s *MemoryStore) List(ctx context.Context) ([]*Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	jobs := make([]*Job, 0, len(s.jobs))

	for _, job := range s.jobs{
		copy := *job
		jobs = append(jobs, &copy)
	}

	return  jobs, nil
}