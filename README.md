# Job Processing System

A concurrent job processing system built in Go that supports asynchronous job execution, retries with exponential backoff, rate limiting, graceful shutdown, and job status tracking.

## Features

* Submit jobs through REST APIs
* Concurrent job processing using worker pools
* Configurable concurrency limits using semaphores
* Retry mechanism with exponential backoff
* Rate limiting
* Panic recovery for worker failures
* Graceful shutdown support
* Metrics endpoint for monitoring job states
* PostgreSQL integration for persistence
* Redis integration for rate limiting
* Dockerized development environment

## Architecture

```text
Client
   |
   v
HTTP Handler
   |
   v
Service Layer
   |
   +----------------+
   |                |
   v                v
 Job Store       Queue
   |                |
   +-------+--------+
           |
           v
      Worker Pool
           |
           v
      Job Execution
```

## Job Lifecycle

```text
CREATED
   |
   v
QUEUED
   |
   v
PROCESSING
   |
   +-------------------+
   |                   |
   v                   v
SUCCESS             FAILED
                        |
                        v
                     RETRY
                        |
                        v
                   EXHAUSTED
```

## Tech Stack

* Go
* PostgreSQL
* Redis
* Docker
* Docker Compose

## API Endpoints

### Submit Job

POST /jobs

Request:

```json
{
  "payload": "hello world"
}
```

Response:

```json
{
  "job_id": "uuid",
  "state": "QUEUED"
}
```

### Get Job

GET /jobs?id=<job_id>

Response:

```json
{
  "job_id": "uuid",
  "state": "SUCCESS"
}
```

### Metrics

GET /metrics

Response:

```json
{
  "queued": 0,
  "processing": 0,
  "success": 5,
  "failed": 1,
  "exhausted": 0
}
```

## Running Locally

### Start dependencies

```bash
docker compose up -d
```

### Run application

```bash
go run cmd/main.go
```

Server runs on:

```text
http://localhost:8080
```

## Design Decisions

### Worker Pool

Workers continuously consume jobs from the queue and process them concurrently.

### Retry Mechanism

Failed jobs are retried using exponential backoff:

```text
1s -> 2s -> 4s -> ...
```

until the configured retry limit is reached.

### Rate Limiting

Redis is used to enforce request rate limits and prevent API abuse.

### Graceful Shutdown

The application listens for termination signals and ensures workers complete ongoing work before shutting down.

## Future Improvements

* Distributed workers
* Dead letter queue
* Prometheus metrics
* Structured logging
* Authentication and authorization
* Kubernetes deployment

## Learning Outcomes

This project was built to explore:

* Goroutines and channels
* Concurrency patterns
* Worker pools
* Context propagation
* Graceful shutdown
* Retry strategies
* Redis integration
* PostgreSQL integration
* Docker-based development
* Backend system design

```
```
