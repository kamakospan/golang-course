// Command golang-sis is an in-memory text-analysis task processor with an
// HTTP API (SIS project, Checkpoint 3).
//
// Startup:  Manager -> worker Pool -> HTTP server.
// Shutdown (Ctrl+C / SIGTERM), all under ONE deadline (-shutdown-timeout):
//  1. http.Server.Shutdown: stop accepting connections, finish in-flight requests;
//  2. Pool.Shutdown: reject new submissions, finish accepted tasks, stop workers.
//
// If the deadline expires, the remaining tasks are canceled and the timeout
// is reported; the program still exits.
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
		ReadHeaderTimeout: 5 * time.Second, // a client cannot hold a connection open forever
	}

	// ctx is canceled on Ctrl+C (SIGINT) or SIGTERM (e.g. docker stop).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("listening on %s (workers=%d queue=%d task-timeout=%v)",
			addr, cfg.Workers, cfg.QueueCapacity, cfg.TaskTimeout)
		// ListenAndServe returns ErrServerClosed after Shutdown: that is normal.
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	select {
	case <-ctx.Done():
		log.Print("shutdown signal received")
	case err := <-serverErr:
		// Could not start (e.g. port busy): stop the workers and exit.
		_ = pool.Shutdown(context.Background())
		return err
	}
	stop() // a second Ctrl+C now kills the program immediately

	return shutdown(srv, pool, shutdownTimeout)
}

// shutdown stops the HTTP server first (no new requests can reach the pool),
// then the pool, both within one deadline.
func shutdown(srv *http.Server, pool *task.Pool, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var errs []error
	if err := srv.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	log.Print("http server stopped, waiting for workers")
	if err := pool.Shutdown(ctx); err != nil {
		errs = append(errs, err) // deadline expired: unfinished tasks were canceled
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	log.Print("all accepted tasks finished, workers stopped, bye")
	return nil
}

// logRequests is a small middleware: it logs method, path, status and time.
func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Printf("%s %s -> %d (%v)", r.Method, r.URL.Path, rec.status, time.Since(start).Round(time.Microsecond))
	})
}

// statusRecorder remembers the status code a handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
