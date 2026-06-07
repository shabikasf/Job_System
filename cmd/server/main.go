package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"

	"job_system/internal/handler"
	"job_system/internal/job"
	"job_system/internal/limiter"
	"job_system/internal/queue"
	"job_system/internal/service"
	"job_system/internal/worker"
)

func main(){
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		os.Getenv("DB_HOST"),
		os.Getenv("DB_PORT"),
		os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"),
		os.Getenv("DB_NAME"),
	)

	db, err := sql.Open("postgres", connStr)

	if err != nil{
		panic(err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: "redis:6379"})


	rateLimiter := limiter.NewRedisRateLimiter(rdb)


	store := job.NewSqlStore(db)
	queue := queue.NewQueue(10)
	service := service.NewJobService(store, queue)
	handler := handler.NewJobHandler(service, rateLimiter)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool := worker.NewPool(3, 2, 5, 3, store, queue)
	pool.Start(ctx)

	http.HandleFunc("/jobs", handler.JobsHandler)
	http.HandleFunc("/metrics", handler.MetricsHandler)

	

	server := &http.Server{Addr: ":8080", Handler: nil}

	go func() {
		log.Println("server started on :8080")

		if err := server.ListenAndServe(); err != nil{
			if err != http.ErrServerClosed {
				log.Fatalf("server failed: %v", err)
			}
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	<-stop
	log.Println("shutting down server...")
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}

	pool.Wait()
	log.Println("server gracefully stopped")

	
}