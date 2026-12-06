package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golang-sis/task"
)

// gate is a fake processor that blocks until released (or until its context
// ends), so tests can hold workers busy without time.Sleep.
type gate struct {
	started chan string
	release chan struct{}
}

func newGate() *gate {
	return &gate{started: make(chan string, 100), release: make(chan struct{})}
}

func (g *gate) Validate(s string) error { return task.TextAnalyzer{}.Validate(s) }

func (g *gate) Process(ctx context.Context, s string) (task.TextStats, error) {
	g.started <- s
	select {
	case <-g.release:
		return task.TextAnalyzer{}.Process(ctx, s)
	case <-ctx.Done():
		return task.TextStats{}, ctx.Err()
	}
}

func (g *gate) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

// setup starts a real HTTP test server on top of a Manager and Pool.
func setup(t *testing.T, p task.Processor, cfg task.Config) (*httptest.Server, *task.Manager, *task.Pool) {
	t.Helper()
	m := task.NewManager(p)
	pool, err := task.NewPoolConfig(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(m, pool).Handler())
	t.Cleanup(func() {
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Shutdown(ctx)
	})
	return srv, m, pool
}

var defaultCfg = task.Config{Workers: 3, QueueCapacity: 10, TaskTimeout: time.Second}

func post(t *testing.T, url, body string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Post(url+"/tasks", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode(t, resp)
}

func get(t *testing.T, url string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode(t, resp)
}

func decode(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("response is not a JSON object: %v", err)
	}
	return out
}

// waitDone polls GET /tasks/{id} until the task leaves queued/processing.
func waitDone(t *testing.T, url string, id int) map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, body := get(t, fmt.Sprintf("%s/tasks/%d", url, id))
		if s := body["status"]; s != "queued" && s != "processing" {
			return body
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %d still %v", id, body["status"])
		}
		time.Sleep(time.Millisecond)
	}
}

// 1, 3, 5, 6: create -> 202 with id + status, then the worker pool
// processes it asynchronously and GET returns the correct result.
func TestCreateAndGet(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, defaultCfg)

	resp, body := post(t, srv.URL, `{"text":"Go is fast. Go is simple! Is Go fun?"}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	id, ok := body["id"].(float64)
	if !ok || id < 1 {
		t.Fatalf("no valid id in %v", body)
	}
	if s := body["status"]; s != "queued" && s != "processing" && s != "completed" {
		t.Fatalf("status = %v", s)
	}
	if loc := resp.Header.Get("Location"); loc != fmt.Sprintf("/tasks/%d", int(id)) {
		t.Fatalf("Location = %q", loc)
	}

	got := waitDone(t, srv.URL, int(id))
	if got["status"] != "completed" {
		t.Fatalf("final status = %v", got["status"])
	}
	res := got["result"].(map[string]any)
	want := map[string]float64{"words": 9, "characters": 36, "sentences": 3, "top_word_count": 3}
	for k, v := range want {
		if res[k] != v {
			t.Errorf("result[%s] = %v, want %v", k, res[k], v)
		}
	}
	if res["top_word"] != "go" {
		t.Errorf("top_word = %v", res["top_word"])
	}
}

// 6: POST returns BEFORE processing finishes (it does not wait for the worker).
func TestCreate_DoesNotWaitForProcessing(t *testing.T) {
	g := newGate()
	srv, _, _ := setup(t, g, defaultCfg)
	resp, body := post(t, srv.URL, `{"text":"hello world"}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	g.waitStarted(t, 1)
	_, now := get(t, fmt.Sprintf("%s/tasks/%v", srv.URL, body["id"]))
	if now["status"] != "processing" {
		t.Fatalf("status while worker is busy = %v, want processing", now["status"])
	}
	close(g.release)
	if got := waitDone(t, srv.URL, int(body["id"].(float64))); got["status"] != "completed" {
		t.Fatalf("final = %v", got["status"])
	}
}

// 2, 5: invalid input and malformed JSON -> 4xx with an error message,
// and no task is created.
func TestCreate_BadRequests(t *testing.T) {
	srv, m, _ := setup(t, task.TextAnalyzer{}, defaultCfg)
	cases := []struct {
		name, body string
		want       int
	}{
		{"empty text", `{"text":""}`, http.StatusUnprocessableEntity},
		{"whitespace only", `{"text":"   "}`, http.StatusUnprocessableEntity},
		{"no letters", `{"text":"!!!"}`, http.StatusUnprocessableEntity},
		{"broken JSON", `{"text":`, http.StatusBadRequest},
		{"not JSON", `hello`, http.StatusBadRequest},
		{"wrong type", `{"text":42}`, http.StatusBadRequest},
		{"missing field", `{}`, http.StatusBadRequest},
		{"unknown field", `{"txt":"hi"}`, http.StatusBadRequest},
		{"two objects", `{"text":"a"}{"text":"b"}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := post(t, srv.URL, tc.body)
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d (%v)", resp.StatusCode, tc.want, body)
			}
			if msg, _ := body["error"].(string); msg == "" {
				t.Fatalf("no error message in %v", body)
			}
		})
	}
	if n := len(m.List()); n != 0 {
		t.Fatalf("%d tasks created by bad requests, want 0", n)
	}
}

func TestCreate_BodyTooLarge(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, defaultCfg)
	big := `{"text":"` + strings.Repeat("a", maxBodyBytes+1) + `"}`
	resp, _ := post(t, srv.URL, big)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
}

// 4: nonexistent and invalid ids.
func TestGet_NotFoundAndBadID(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, defaultCfg)
	if resp, body := get(t, srv.URL+"/tasks/999"); resp.StatusCode != http.StatusNotFound || body["error"] == nil {
		t.Fatalf("GET /tasks/999 = %d %v, want 404 with error", resp.StatusCode, body)
	}
	for _, id := range []string{"abc", "0", "-1"} {
		if resp, _ := get(t, srv.URL+"/tasks/"+id); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("GET /tasks/%s = %d, want 400", id, resp.StatusCode)
		}
	}
}

func TestWrongMethod(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, defaultCfg)
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/tasks/1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE = %d, want 405", resp.StatusCode)
	}
}

// 7: many clients at once: every request succeeds, ids are unique, every
// task gets its own correct result. Run with -race.
func TestConcurrentRequests(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, task.Config{Workers: 4, QueueCapacity: 100, TaskTimeout: time.Second})
	const n = 50
	ids := make([]int, n)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			text := strings.TrimSpace(strings.Repeat("word ", i+1)) // i+1 words
			resp, err := http.Post(srv.URL+"/tasks", "application/json",
				strings.NewReader(fmt.Sprintf(`{"text":%q}`, text)))
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			if resp.StatusCode != http.StatusAccepted {
				errs <- fmt.Errorf("request %d: status %d", i, resp.StatusCode)
				return
			}
			ids[i] = int(body["id"].(float64))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	seen := map[int]bool{}
	for i, id := range ids {
		if seen[id] {
			t.Fatalf("duplicate id %d", id)
		}
		seen[id] = true
		got := waitDone(t, srv.URL, id)
		if got["status"] != "completed" {
			t.Fatalf("task %d = %v", id, got["status"])
		}
		if words := got["result"].(map[string]any)["words"]; words != float64(i+1) {
			t.Fatalf("task %d words = %v, want %d", id, words, i+1)
		}
	}
}

// 8: full queue -> 503 + Retry-After, the rejected task is not stored,
// accepted ones still complete.
func TestCreate_QueueFull(t *testing.T) {
	g := newGate()
	srv, m, _ := setup(t, g, task.Config{Workers: 1, QueueCapacity: 1, TaskTimeout: time.Second})

	if resp, _ := post(t, srv.URL, `{"text":"one"}`); resp.StatusCode != http.StatusAccepted {
		t.Fatal("first not accepted")
	}
	g.waitStarted(t, 1) // the only worker is busy
	if resp, _ := post(t, srv.URL, `{"text":"two"}`); resp.StatusCode != http.StatusAccepted {
		t.Fatal("second not accepted (fills the queue)")
	}
	resp, body := post(t, srv.URL, `{"text":"three"}`)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" || body["error"] == nil {
		t.Fatalf("missing Retry-After or error: %v", body)
	}
	if n := len(m.List()); n != 2 {
		t.Fatalf("stored tasks = %d, want 2", n)
	}
	close(g.release)
	for _, id := range []int{1, 2} {
		if got := waitDone(t, srv.URL, id); got["status"] != "completed" {
			t.Fatalf("task %d = %v", id, got["status"])
		}
	}
}

// 9: the HTTP request context ends right after 202, but the accepted task
// keeps running under the pool's context and completes.
func TestRequestCancel_DoesNotCancelAcceptedTask(t *testing.T) {
	g := newGate()
	m := task.NewManager(g)
	pool, _ := task.NewPoolConfig(m, defaultCfg)
	defer pool.Shutdown(context.Background())
	h := New(m, pool).Handler()

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"keep going"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	g.waitStarted(t, 1)
	cancel() // client disconnects
	close(g.release)

	if err := pool.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, _ := m.Get(1); got.Status != task.StatusCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
}

// 9: an already canceled request creates nothing.
func TestRequestCancel_BeforeAccept(t *testing.T) {
	m := task.NewManager(task.TextAnalyzer{})
	pool, _ := task.NewPoolConfig(m, defaultCfg)
	defer pool.Shutdown(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"too late"}`)).WithContext(ctx)
	New(m, pool).Handler().ServeHTTP(httptest.NewRecorder(), req)
	if n := len(m.List()); n != 0 {
		t.Fatalf("canceled request created %d tasks", n)
	}
}

// 10: a task that exceeds the processing timeout is reported as failed with
// a timeout error, never as completed, and has no result.
func TestTaskTimeout_ShownAsFailed(t *testing.T) {
	g := newGate() // never released: only the timeout can end processing
	srv, _, _ := setup(t, g, task.Config{Workers: 1, QueueCapacity: 5, TaskTimeout: 30 * time.Millisecond})
	_, body := post(t, srv.URL, `{"text":"slow"}`)
	got := waitDone(t, srv.URL, int(body["id"].(float64)))
	if got["status"] != "failed" || got["result"] != nil {
		t.Fatalf("got %v, want failed without result", got)
	}
	if msg, _ := got["error"].(string); !strings.Contains(msg, "timed out") {
		t.Fatalf("error = %q, want timeout", msg)
	}
}

// 11, 12: graceful shutdown of a real http.Server + pool: in-flight work
// finishes, workers stop, new submissions are rejected with 503.
func TestGracefulShutdown(t *testing.T) {
	g := newGate()
	m := task.NewManager(g)
	pool, _ := task.NewPoolConfig(m, task.Config{Workers: 2, QueueCapacity: 5, TaskTimeout: 5 * time.Second})
	ts := httptest.NewServer(New(m, pool).Handler())
	defer ts.Close()

	for i := 0; i < 3; i++ {
		if resp, _ := post(t, ts.URL, `{"text":"accepted before shutdown"}`); resp.StatusCode != http.StatusAccepted {
			t.Fatal("not accepted")
		}
	}
	g.waitStarted(t, 2) // 2 running, 1 queued

	shutdownErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownErr <- pool.Shutdown(ctx)
	}()

	// 12: once shutdown has begun, POST is rejected with 503 and stores nothing.
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, body := post(t, ts.URL, `{"text":"too late"}`)
		if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(body["error"].(string), "shutting down") {
			break
		}
		// 202 is possible only before Shutdown has closed the pool; such a
		// task was accepted, so it must also complete (checked below).
		if time.Now().After(deadline) {
			t.Fatalf("still accepting during shutdown: %d %v", resp.StatusCode, body)
		}
		time.Sleep(time.Millisecond)
	}

	close(g.release)
	if err := <-shutdownErr; err != nil {
		t.Fatalf("Shutdown = %v, want nil", err)
	}
	// 11: every accepted task finished, none is left queued/processing.
	for _, tk := range m.List() {
		if tk.Status != task.StatusCompleted {
			t.Fatalf("task %d = %s after graceful shutdown", tk.ID, tk.Status)
		}
	}
	// GET still works on the server; the pool is the part that stopped.
	if resp, _ := get(t, ts.URL+"/tasks/1"); resp.StatusCode != http.StatusOK {
		t.Fatalf("GET after pool shutdown = %d", resp.StatusCode)
	}
}

// 11: shutdown deadline expires -> timeout reported, unfinished tasks are
// canceled (not completed, not stuck), workers still terminate.
func TestShutdownTimeout(t *testing.T) {
	g := newGate() // never released
	m := task.NewManager(g)
	pool, _ := task.NewPoolConfig(m, task.Config{Workers: 1, QueueCapacity: 5})
	h := New(m, pool).Handler()
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"stuck"}`)))
		if rec.Code != http.StatusAccepted {
			t.Fatal("not accepted")
		}
	}
	g.waitStarted(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := pool.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want DeadlineExceeded", err)
	}
	for _, tk := range m.List() {
		if tk.Status != task.StatusCanceled {
			t.Fatalf("task %d = %s, want canceled", tk.ID, tk.Status)
		}
	}
}

func TestListTasks(t *testing.T) {
	srv, _, _ := setup(t, task.TextAnalyzer{}, defaultCfg)
	resp, err := http.Get(srv.URL + "/tasks")
	if err != nil {
		t.Fatal(err)
	}
	var empty []any
	_ = json.NewDecoder(resp.Body).Decode(&empty)
	resp.Body.Close()
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty list = %v, want []", empty)
	}
	post(t, srv.URL, `{"text":"a"}`)
	post(t, srv.URL, `{"text":"b"}`)
	resp, _ = http.Get(srv.URL + "/tasks")
	var list []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	if len(list) != 2 || list[0]["id"] != float64(1) || list[1]["id"] != float64(2) {
		t.Fatalf("list = %v", list)
	}
}
