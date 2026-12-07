// start: manager -> pool -> http server
// ctrl+c: stop http server, then pool, both under one timeout
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang-sis/httpapi"
	"golang-sis/task"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	workers := flag.Int("workers", 3, "number of worker goroutines")
	queue := flag.Int("queue", 10, "task queue capacity")
	taskTimeout := flag.Duration("task-timeout", 5*time.Second, "max processing time per task (0 = no limit)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "max time to wait during shutdown")
	flag.Parse()

	if err := run(*addr, task.Config{Workers: *workers, QueueCapacity: *queue, TaskTimeout: *taskTimeout}, *shutdownTimeout); err != nil {
		log.Printf("error: %v", err)
		os.Exit(1)
	}
}

func run(addr string, cfg task.Config, shutdownTimeout time.Duration) error {
	m := task.NewManager(task.TextAnalyzer{})
	pool, err := task.NewPoolConfig(m, cfg)
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           logRequests(httpapi.New(m, pool).Handler()),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// ctx gets canceled on ctrl+c / SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("listening on %s (workers=%d queue=%d task-timeout=%v)",
			addr, cfg.Workers, cfg.QueueCapacity, cfg.TaskTimeout)
		// ErrServerClosed after Shutdown is normal
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	select {
	case <-ctx.Done():
		log.Print("shutdown signal received")
	case err := <-serverErr: // e.g. port busy
		_ = pool.Shutdown(context.Background())
		return err
	}
	stop() // second ctrl+c kills it immediately

	return shutdown(srv, pool, shutdownTimeout)
}

// http first (no new requests), then pool
func shutdown(srv *http.Server, pool *task.Pool, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var errs []error
	if err := srv.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	log.Print("http server stopped, waiting for workers")
	if err := pool.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	log.Print("all accepted tasks finished, workers stopped, bye")
	return nil
}

// middleware: logs method, path, status, time
func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Printf("%s %s -> %d (%v)", r.Method, r.URL.Path, rec.status, time.Since(start).Round(time.Microsecond))
	})
}

// catches WriteHeader so we know the status code for the log
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
