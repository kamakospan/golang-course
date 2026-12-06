// Package httpapi exposes the task processor over HTTP with net/http.
//
// Every handler only talks to the worker pool and the Manager, which are
// already safe for concurrent use, so the server can handle many requests
// at once (net/http runs each request in its own goroutine).
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"golang-sis/task"
)

// maxBodyBytes limits the request body so a huge upload cannot exhaust memory.
const maxBodyBytes = 1 << 20 // 1 MiB

// Server holds what the handlers need. It has no state of its own.
type Server struct {
	m    *task.Manager
	pool *task.Pool
}

// New returns a Server for the given Manager and Pool.
func New(m *task.Manager, pool *task.Pool) *Server {
	return &Server{m: m, pool: pool}
}

// Handler returns the HTTP routes. Method + path patterns (Go 1.22+) make
// the mux answer 405 Method Not Allowed for a wrong method by itself.
//
//	POST /tasks       create a task and submit it to the worker pool (202)
//	GET  /tasks/{id}  current state and result of one task
//	GET  /tasks       all tasks
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.createTask)
	mux.HandleFunc("GET /tasks/{id}", s.getTask)
	mux.HandleFunc("GET /tasks", s.listTasks)
	return mux
}

// createRequest is the JSON body of POST /tasks.
type createRequest struct {
	Text *string `json:"text"` // pointer: tells "field missing" apart from ""
}

// statsJSON is the result of a completed task.
type statsJSON struct {
	Words        int    `json:"words"`
	Characters   int    `json:"characters"`
	Bytes        int    `json:"bytes"`
	Letters      int    `json:"letters"`
	Sentences    int    `json:"sentences"`
	TopWord      string `json:"top_word"`
	TopWordCount int    `json:"top_word_count"`
}

// taskJSON is how a task is shown to clients.
type taskJSON struct {
	ID     task.ID    `json:"id"`
	Status string     `json:"status"`
	Text   string     `json:"text,omitempty"`
	Result *statsJSON `json:"result,omitempty"` // only when completed
	Error  string     `json:"error,omitempty"`  // only when failed / canceled
}

type errorJSON struct {
	Error string `json:"error"`
}

func toJSON(t task.Task, withText bool) taskJSON {
	out := taskJSON{ID: t.ID, Status: t.Status.String(), Error: t.Err}
	if withText {
		out.Text = t.Input
	}
	if t.Status == task.StatusCompleted {
		r := t.Result
		out.Result = &statsJSON{
			Words: r.Words, Characters: r.Runes, Bytes: r.Bytes, Letters: r.Letters,
			Sentences: r.Sentences, TopWord: r.TopWord, TopWordCount: r.TopWordCount,
		}
	}
	return out
}

// createTask: decode JSON -> validate -> create -> submit to the pool ->
// 202 Accepted with the id and current status. It never waits for processing.
func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // {"txt": "..."} is a client mistake, say so

	var req createRequest
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body is larger than 1 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, "malformed JSON: "+err.Error())
		return
	}
	if dec.Decode(&struct{}{}) != io.EOF { // only one JSON object is allowed
		writeError(w, http.StatusBadRequest, "malformed JSON: unexpected data after the object")
		return
	}
	if req.Text == nil {
		writeError(w, http.StatusBadRequest, `missing field "text"`)
		return
	}

	// r.Context() is passed only so a request that is already canceled does
	// not create a task. The task itself runs under the pool's own context:
	// a client disconnecting after 202 does NOT cancel accepted work.
	t, err := s.pool.Add(r.Context(), *req.Text)
	switch {
	case err == nil:
		w.Header().Set("Location", fmt.Sprintf("/tasks/%d", t.ID))
		writeJSON(w, http.StatusAccepted, toJSON(t, false))
	case errors.Is(err, task.ErrInvalidInput):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, task.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
	case errors.Is(err, task.ErrPoolClosed):
		writeError(w, http.StatusServiceUnavailable, "server is shutting down, not accepting tasks")
	case r.Context().Err() != nil:
		// The client is gone; nobody will read a response.
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// getTask returns the task's current state, and the result when completed.
func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "task id must be a positive integer")
		return
	}
	t, err := s.m.Get(task.ID(id))
	if errors.Is(err, task.ErrTaskNotFound) {
		writeError(w, http.StatusNotFound, fmt.Sprintf("task %d not found", id))
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, toJSON(t, true))
}

// listTasks returns every task, ordered by id.
func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks := s.m.List()
	out := make([]taskJSON, 0, len(tasks)) // [] not null when empty
	for _, t := range tasks {
		out = append(out, toJSON(t, false))
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client may be gone; nothing useful to do with the error
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorJSON{Error: msg})
}
