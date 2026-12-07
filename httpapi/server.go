// http layer. each request runs in its own goroutine,
// manager + pool are already safe for that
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

const maxBodyBytes = 1 << 20 // 1 MiB

type Server struct {
	m    *task.Manager
	pool *task.Pool
}

func New(m *task.Manager, pool *task.Pool) *Server {
	return &Server{m: m, pool: pool}
}

// method in pattern (go 1.22) -> mux gives 405 for wrong method by itself
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.createTask)
	mux.HandleFunc("GET /tasks/{id}", s.getTask)
	mux.HandleFunc("GET /tasks", s.listTasks)
	return mux
}

type createRequest struct {
	Text *string `json:"text"` // pointer: nil = field missing, "" = empty text
}

type statsJSON struct {
	Words        int    `json:"words"`
	Characters   int    `json:"characters"`
	Bytes        int    `json:"bytes"`
	Letters      int    `json:"letters"`
	Sentences    int    `json:"sentences"`
	TopWord      string `json:"top_word"`
	TopWordCount int    `json:"top_word_count"`
}

type taskJSON struct {
	ID     task.ID    `json:"id"`
	Status string     `json:"status"`
	Text   string     `json:"text,omitempty"`
	Result *statsJSON `json:"result,omitempty"`
	Error  string     `json:"error,omitempty"`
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

// json -> validate -> Add -> 202 right away (doesn't wait for processing)
func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // {"txt": ...} -> 400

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
	if dec.Decode(&struct{}{}) != io.EOF { // only one json object
		writeError(w, http.StatusBadRequest, "malformed JSON: unexpected data after the object")
		return
	}
	if req.Text == nil {
		writeError(w, http.StatusBadRequest, `missing field "text"`)
		return
	}

	// request ctx only stops creating; after 202 the task runs on the pool's ctx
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
		// client left, nobody to answer
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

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

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks := s.m.List()
	out := make([]taskJSON, 0, len(tasks)) // so empty = [] not null
	for _, t := range tasks {
		out = append(out, toJSON(t, false))
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorJSON{Error: msg})
}
