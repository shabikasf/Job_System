package handler

import (
	"encoding/json"
	"net/http"
	"log"

	"job_system/internal/limiter"
	"job_system/internal/service"
)

type JobHandler struct {
	service *service.JobService
	rateLimter *limiter.RedisRateLimiter
}

type SubmitJobRequest struct {
	Payload string `json:"payload"`
}

func NewJobHandler(service *service.JobService, rateLimiter *limiter.RedisRateLimiter) *JobHandler {
	return &JobHandler{
		service: service,
		rateLimter: rateLimiter,
	}
}

func (jh *JobHandler) JobsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {

	case http.MethodPost:
		jh.submitJob(w, r)

	case http.MethodGet:
		jh.getJob(w, r)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (jh *JobHandler) submitJob(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	rCtx := r.Context()

	allowed := jh.rateLimter.Allow(rCtx)

	log.Printf("rate limit allowed=%v", allowed)

	if !allowed {
		http.Error(w, "too many requests", http.StatusTooManyRequests)
		return
	}

	var req SubmitJobRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	res, err := jh.service.SubmitJob(rCtx, []byte(req.Payload))
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)

	if err := json.NewEncoder(w).Encode(res); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

func (jh *JobHandler) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")

	if id == "" {
		http.Error(w, "missing job id", http.StatusBadRequest)
		return
	}

	rCtx := r.Context()

	res, err := jh.service.GetJob(rCtx, id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(res); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

func (jh *JobHandler) MetricsHandler(w http.ResponseWriter, r *http.Request) {
	rCtx := r.Context()

	res, err := jh.service.GetJobMetrics(rCtx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(res); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}