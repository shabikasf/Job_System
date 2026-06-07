package job

import (
	"context"
	"database/sql"
	"time"

	_ "github.com/lib/pq"
)

type SqlStore struct{
	db *sql.DB
}

func NewSqlStore(db *sql.DB) *SqlStore{
	return &SqlStore{
		db: db,
	}
}


func (store *SqlStore) Create(ctx context.Context, job *Job) error{
    query := `
        INSERT INTO jobs (
            job_id,
            payload,
            state,
            result,
            error,
            attempts,
            max_retries,
            created_at,
            updated_at
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    `

	_, err := store.db.ExecContext(
		ctx, 
		query, 
		job.ID,
        job.Payload,
        job.State,
        job.Result,
        job.Error,
        job.Attempts,
        job.MaxRetries,
        job.CreatedAt,
        job.UpdatedAt,
	)

	return err
}

func (store *SqlStore) Get(ctx context.Context, id string) (*Job, error) {
    query := `
        SELECT
            job_id,
            payload,
            state,
            result,
            error,
            attempts,
            max_retries,
            created_at,
            updated_at
        FROM jobs
        WHERE job_id = $1
    `

    var job Job

    err := store.db.QueryRowContext(ctx, query, id).Scan(
        &job.ID,
        &job.Payload,
        &job.State,
        &job.Result,
        &job.Error,
        &job.Attempts,
        &job.MaxRetries,
        &job.CreatedAt,
        &job.UpdatedAt,
    )

    if err == sql.ErrNoRows {
        return nil, ErrJobNotFound
    }

    if err != nil {
        return nil, err
    }

    return &job, nil
}

func (store *SqlStore) UpdateState(ctx context.Context, id string, newState State) error{
	tx, err := store.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }

    defer tx.Rollback()

    var job Job

	err = tx.QueryRowContext(ctx, `
        SELECT
            job_id,
            payload,
            state,
            result,
            error,
            attempts,
            max_retries,
            created_at,
            updated_at
        FROM jobs
        WHERE job_id = $1
        FOR UPDATE
    `, id).Scan(
        &job.ID,
        &job.Payload,
        &job.State,
        &job.Result,
        &job.Error,
        &job.Attempts,
        &job.MaxRetries,
        &job.CreatedAt,
        &job.UpdatedAt,
    )
    if err == sql.ErrNoRows {
        return ErrJobNotFound
    }

    if err != nil {
        return err
    }


    if !job.canTransition(newState) {
        return ErrInvalidTransition
    }

    query := `
        UPDATE jobs
        SET state = $1,
            updated_at = $2
        WHERE job_id = $3
    `

    _, err = tx.ExecContext(
		ctx,
        query,
        newState,
        time.Now(),
        id,
    )

	if err != nil{
		return nil
	}

    return tx.Commit()
}

func (store *SqlStore) UpdateAttempts(ctx context.Context, id string) error{
	tx, err := store.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }

    defer tx.Rollback()

    var job Job

	err = tx.QueryRowContext(ctx, `
        SELECT
            job_id,
            payload,
            state,
            result,
            error,
            attempts,
            max_retries,
            created_at,
            updated_at
        FROM jobs
        WHERE job_id = $1
        FOR UPDATE
    `, id).Scan(
        &job.ID,
        &job.Payload,
        &job.State,
        &job.Result,
        &job.Error,
        &job.Attempts,
        &job.MaxRetries,
        &job.CreatedAt,
        &job.UpdatedAt,
    )
    if err == sql.ErrNoRows {
        return ErrJobNotFound
    }

    if err != nil {
        return err
    }

    query := `
        UPDATE jobs
        SET attempts = $1,
            updated_at = $2
        WHERE job_id = $3
    `

    _, err = tx.ExecContext(
		ctx,
        query,
        job.Attempts+1,
        time.Now(),
        id,
    )

	if err != nil{
		return nil
	}

    return tx.Commit()	

}

func (store *SqlStore) Delete(ctx context.Context, id string) error{
    result, err := store.db.ExecContext(
		ctx,
        "DELETE FROM jobs WHERE job_id = $1",
        id,
    )
    if err != nil {
        return err
    }

    rows, err := result.RowsAffected()
    if err != nil {
        return err
    }

    if rows == 0 {
        return ErrJobNotFound
    }

    return nil
}

func (store *SqlStore) List(ctx context.Context) ([]*Job, error) {
    rows, err := store.db.QueryContext(
		ctx,
		`
        SELECT
            job_id,
            payload,
            state,
            result,
            error,
            attempts,
            max_retries,
            created_at,
            updated_at
        FROM jobs
    `)
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var jobs []*Job

    for rows.Next() {
        var job Job

        err := rows.Scan(
            &job.ID,
            &job.Payload,
            &job.State,
            &job.Result,
            &job.Error,
            &job.Attempts,
            &job.MaxRetries,
            &job.CreatedAt,
            &job.UpdatedAt,
        )
        if err != nil {
            return nil, err
        }

        jobs = append(jobs, &job)
    }

    return jobs, rows.Err()
}