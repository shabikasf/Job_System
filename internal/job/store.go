package job

import (
	"context"
)

type Store interface {
    Create(ctx context.Context, job *Job) error
    Get(ctx context.Context, id string) (*Job, error)
    UpdateState(ctx context.Context, id string, state State) error
    UpdateAttempts(ctx context.Context, id string) error
    List(ctx context.Context) ([]*Job, error)
}