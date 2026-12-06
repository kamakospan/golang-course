# golang-sis — Text Analysis Task Processor

SIS project for **Golang Application Development (KBTU, Fall 2026)**.

- **Checkpoint 1 — Core Go:** create, validate, store and process text-analysis tasks in memory.
- **Checkpoint 2 — Concurrent Processing:** tasks are submitted to a bounded queue
  and processed by a pool of worker goroutines.
- **Checkpoint 3 — Application Integration (this version):** HTTP API with `net/http`,
  context cancellation and timeouts, graceful shutdown, HTTP integration tests.
  All Checkpoint 1 and 2 functionality still works.

## What it does

A **task** is one piece of text to analyze. Processing a task produces statistics:

| Field | Meaning |
| --- | --- |
| `Words` | words separated by whitespace (`strings.Fields`) |
| `Runes` | characters (Unicode code points) — `utf8.RuneCountInString` |
| `Bytes` | size in UTF-8 bytes — `len` (Cyrillic letters take 2 bytes) |
| `Letters` | letters of any alphabet (`unicode.IsLetter`) |
| `Sentences` | sentence endings; a run of `.` `!` `?` counts once (`"..."` = 1, `"?!"` = 1) |
| `TopWord`, `TopWordCount` | most frequent word (lower-cased, punctuation trimmed; ties → alphabetically first) |

Example:

```
Input:  "Go is fast. Go is simple! Is Go fun?"
Result: words=9 runes=36 bytes=36 letters=25 sentences=3 top="go" x3
```

**Validation rules:** text is rejected with `ErrInvalidInput` when there is nothing to analyze:
it is empty, whitespace only, or contains no letters or digits (e.g. `"!!!"`).

## How to run

Requires **Go 1.27** (no external dependencies).

```bash
go build -o golang-sis .        # build
./golang-sis                    # or: go run .   -> listens on :8080
./golang-sis -addr :9000 -workers 4 -queue 20 -task-timeout 3s -shutdown-timeout 15s
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-addr` | `:8080` | HTTP listen address |
| `-workers` | `3` | worker goroutines |
| `-queue` | `10` | bounded queue capacity |
| `-task-timeout` | `5s` | max processing time of one task (`0` = no limit) |
| `-shutdown-timeout` | `10s` | max time to wait for HTTP server + workers on shutdown |

Stop with **Ctrl+C** (SIGINT) or `kill` (SIGTERM): the server shuts down gracefully (see below).

## Tests

```bash
go test ./...           # all tests
go test -race ./...     # same tests with the race detector
go vet ./...
gofmt -l .              # prints nothing when the code is formatted
```

## HTTP API

All bodies are JSON (`Content-Type: application/json`). Errors always look like `{"error": "..."}`.

### `POST /tasks` — create a task

Validates the text, creates a task, submits it to the worker pool and returns **immediately**
(it does not wait for processing).

```bash
curl -i -X POST localhost:8080/tasks -d '{"text":"Go is fast. Go is simple! Is Go fun?"}'
```

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/1

{"id":1,"status":"queued"}
```

| Situation | Status | Example body |
| --- | --- | --- |
| accepted | `202 Accepted` + `Location` | `{"id":1,"status":"queued"}` |
| malformed JSON, wrong type, missing `text`, unknown field, two objects | `400 Bad Request` | `{"error":"malformed JSON: unexpected EOF"}` |
| text fails validation (empty, whitespace, no letters/digits) | `422 Unprocessable Entity` | `{"error":"create task: text is empty or whitespace only: invalid task input"}` |
| body larger than 1 MiB | `413 Request Entity Too Large` | `{"error":"request body is larger than 1 MiB"}` |
| queue is full | `503 Service Unavailable` + `Retry-After: 1` | `{"error":"task queue is full, try again later"}` |
| server is shutting down | `503 Service Unavailable` | `{"error":"server is shutting down, not accepting tasks"}` |

A rejected request (400/422/503) never leaves a task behind.

### `GET /tasks/{id}` — task state and result

```bash
curl localhost:8080/tasks/1
```

```json
{"id":1,"status":"completed","text":"Go is fast. Go is simple! Is Go fun?",
 "result":{"words":9,"characters":36,"bytes":36,"letters":25,"sentences":3,"top_word":"go","top_word_count":3}}
```

- `status`: `queued`, `processing`, `completed`, `failed` or `canceled`.
- `result` is present only when `completed`; `error` only when `failed`/`canceled`, e.g.
  `{"id":7,"status":"failed","text":"...","error":"processing timed out: context deadline exceeded"}`.
- `404 Not Found` for an unknown id (`{"error":"task 42 not found"}`), `400` for a non-numeric or
  non-positive id.

### `GET /tasks` — all tasks

Returns a JSON array ordered by id (`[]` when empty), without the input text.

Any other method on these paths returns `405 Method Not Allowed` (method-aware `http.ServeMux` patterns).

## How the HTTP API uses the worker pool

```
client ──POST /tasks──> handler ──pool.Add(r.Context(), text)──> Manager.Create (Pending)
                                                                 Pool.Submit    (Queued) ──> [queue] ──> worker
       <──202 {id, queued}──                                                                  │
client ──GET /tasks/{id}──> handler ──Manager.Get──> copy of the task (under RLock) <─────────┘ result stored
```

- The handler **never processes text itself**: `Pool.Add` creates the task and puts its ID into the
  bounded queue; a worker goroutine processes it later. That is why the answer is `202 Accepted`.
- `Submit` never blocks: if the queue is full the request gets `503` right away instead of hanging.
  `Add` then removes the just-created task, so no orphan `pending` task stays in memory.
- `net/http` serves every request in its own goroutine. Handlers keep no state; all shared data is in
  the `Manager` (`sync.RWMutex`) and the `Pool` (`sync.Mutex` + channel), so concurrent requests are safe.

## Cancellation and timeouts

```
pool base context (owned by the Pool, canceled only by a forced shutdown)
   └── per-task context = context.WithTimeout(base, TaskTimeout)   -> passed to Processor.Process(ctx, text)
HTTP request context (r.Context()) -> only checked BEFORE the task is accepted
```

- **Per-task timeout** (`-task-timeout`, `context.WithTimeout`). Each worker gives every task its own
  deadline. `TextAnalyzer.Process` checks `ctx.Err()` at the start and every 4096 runes, so a long
  text stops early. A timed-out task becomes **`failed`** with `"processing timed out: context
  deadline exceeded"`, never `completed`. `cancel()` is always called (`defer`) to free the timer.
- **Late results are not trusted.** If a processor ignores the context and returns "success" after the
  deadline, `Manager.finish` sees `ctx.Err() != nil` and marks the task failed anyway.
- **Request context does not cancel accepted work.** The task runs under the pool's context, not
  `r.Context()`. A client that disconnects after `202` does not stop its task (tested). A request that
  is already canceled before acceptance creates nothing.
- **Cancellation on forced shutdown.** If the shutdown deadline expires, the pool cancels its base
  context: running tasks get `ctx.Done()` and end **`canceled`**; tasks still waiting in the queue are
  marked **`canceled`** without being processed. No task is left `queued`/`processing` and no worker
  goroutine is left running.
- `Manager.ProcessContext(ctx, id)` gives the synchronous Checkpoint 1 path the same behaviour.

## Graceful shutdown

On SIGINT/SIGTERM (`signal.NotifyContext`) `main` creates **one** deadline
(`context.WithTimeout(-shutdown-timeout)`) and then:

1. **`http.Server.Shutdown(ctx)`** — closes the listener (no new connections) and waits for in-flight
   requests to finish. After this no request can reach the pool.
2. **`Pool.Shutdown(ctx)`** — under `Pool.mu` sets `closed = true` and closes the queue channel, so any
   new submission gets `ErrPoolClosed` (HTTP `503`) and a send on a closed channel is impossible.
   Workers keep `range`-ing over the closed channel, finish every task that was already accepted,
   then exit (`wg.Done()`).
3. Shutdown waits for the workers (`wg.Wait()` in a helper goroutine) **or** the deadline, whichever
   comes first:
   - workers done → returns `nil`, log `all accepted tasks finished, workers stopped`;
   - deadline expired → cancels the base context (see above), waits for workers to exit (at most
     1 more second, a guard against a processor that ignores its context) and returns an error that
     wraps `context.DeadlineExceeded`; `main` logs it and exits with code 1. In this case completing
     all accepted tasks is not guaranteed — they are reported as `canceled`.

Calling `Pool.Shutdown` twice is safe. A second Ctrl+C during shutdown kills the program immediately.

## How tasks are created and submitted

```go
m := task.NewManager(task.TextAnalyzer{})
pool, _ := task.NewPool(m, 3, 5)   // 3 workers, queue capacity 5

t, err := m.Create("Go is fast")   // validated and stored as Pending
err = pool.Submit(t.ID)            // returns immediately, task becomes Queued
got, _ := m.Get(t.ID)              // can be read at any time, even while workers run
pool.Shutdown(ctx)                 // stop accepting, finish queued tasks, wait for workers (or ctx deadline)
```

`Submit` does **not** wait for processing. A worker picks the task up later.
The synchronous `m.Process(id)` from Checkpoint 1 is still available for pending tasks.

## Concurrency architecture

```
                      bounded queue
 Submit(id) ──────>  [ chan ID, cap 5 ]
                       │      │      │
                       v      v      v
                   worker 1 worker 2 worker 3      (fixed number of goroutines)
                       │      │      │
                       └──────┼──────┘
                              v
                  Manager: map[ID]*Task  ◄──── Get / List / Create from any goroutine
                  protected by sync.RWMutex
```

- **Worker pool.** `NewPool` starts a fixed number of worker goroutines (`3` by default,
  at least 2 in the tests). Each worker runs `for id := range queue { ... }`, so it stays alive
  and takes the next task after finishing one. Tasks finish in any order.
- **Bounded queue.** The queue is a buffered channel `chan ID` with a fixed capacity (`-queue`, default `10`).
  It never grows, and `Submit` never starts extra goroutines.
- **Full queue → rejected.** `Submit` uses a non-blocking send (`select` with `default`).
  If there is no free slot it returns `ErrQueueFull` and the task goes back to `Pending`,
  so it can be submitted again later. Because `Submit` never blocks, a caller can never hang on
  a stopped pool.
- **Only IDs go through the channel.** The task itself stays in the Manager; workers read and
  update it through Manager methods under the lock.

## Task lifecycle

```
Pending ──Submit──> Queued ──worker──> Processing ──ok────> Completed
   ▲                  │                    │
   └──queue full──────┘                    ├──error / timeout──> Failed
                      │                    │
                      └─forced shutdown────┴──> Canceled

Pending ──Process() (synchronous, Checkpoint 1)──> Processing
```

| From | Operation | To |
| --- | --- | --- |
| Pending | `Submit` (pool) | Queued |
| Queued | rolled back because the queue is full | Pending |
| Queued | a worker takes it | Processing |
| Pending | `Process` (synchronous) | Processing |
| Processing | processor succeeded | Completed |
| Processing | processor returned an error | Failed |
| Processing | task timeout (`context.DeadlineExceeded`) | Failed |
| Queued, Processing | forced shutdown (base context canceled) | Canceled |
| Completed, Failed, Canceled | — (final states) | — |

Anything else returns `ErrInvalidTransition` and leaves the task unchanged. For example,
submitting a task that is already queued, processing or completed is rejected, and the synchronous
`Process` refuses a task that is queued for the pool. Each task also records which worker processed
it (`Worker`, `0` for the synchronous path).

## Synchronization: what is shared and how it is protected

| Shared data | Who uses it | Protection |
| --- | --- | --- |
| `Manager.tasks` map, `nextID` | Create, Get, List, workers | `sync.RWMutex` (`Lock` for writes, `RLock` for Get/List) |
| fields of each `*Task` (Status, Result, Err, Worker) | workers, readers | the same Manager mutex: protecting only the map would not protect the objects inside it |
| `Pool.closed` + sending to / closing the queue | Submit, Shutdown | `Pool.mu` (`sync.Mutex`) |
| queue | Submit sends, workers receive | the channel itself |
| number of running workers | Shutdown | `sync.WaitGroup` |

Important points:

- **Check-and-change is atomic.** "Is the task pending/queued? → set Processing" happens inside one
  lock (`Manager.begin`), so two goroutines can never start the same task.
- **No lock during processing.** A worker takes the lock to move the task to `Processing`, unlocks,
  runs the analyzer, then locks again to store the result. Other goroutines can read and create
  tasks while text is being analyzed.
- **Getters return copies** made under the lock, so callers never see a half-updated task and
  cannot change stored tasks directly.
- **No deadlocks.** Lock order is always `Pool.mu` → `Manager.mu`, never the other way. Workers only
  take `Manager.mu`. `Shutdown` releases `Pool.mu` before waiting for the workers.

## Stopping the workers

`Shutdown(ctx)` (details in **Graceful shutdown** above):

1. Under `Pool.mu`: sets `closed = true` and closes the queue channel. From now on `Submit`
   returns `ErrPoolClosed` (the task stays `Pending`). Because `Submit` checks `closed` and sends
   under the same mutex, a send on the closed channel (panic) is impossible.
2. Workers keep receiving: `range` over a closed channel still delivers everything that was
   already buffered, so **accepted tasks are not lost**. When the queue is empty the loop ends
   and the worker calls `wg.Done()`.
3. `wg.Wait()` returns when all workers have exited.

Calling `Shutdown` a second time is a no-op. The pool owns the queue channel: only the pool sends
to it and only `Shutdown` closes it.

## Project structure

```
golang-sis/
├── go.mod
├── main.go            HTTP server, flags, signal handling, graceful shutdown, logging middleware
├── httpapi/
│   ├── server.go      handlers: POST /tasks, GET /tasks/{id}, GET /tasks; JSON + status codes
│   └── server_test.go Checkpoint 3 HTTP tests (httptest)
└── task/
    ├── errors.go      sentinel errors (ErrInvalidInput, ErrTaskNotFound, ErrInvalidTransition,
    │                  ErrQueueFull, ErrPoolClosed, ErrInvalidConfig)
    ├── task.go        Task, Status, lifecycle methods Enqueue / Unqueue / Start / Complete / Fail
    ├── analyzer.go    Processor interface, TextAnalyzer, TextStats
    ├── manager.go     Manager: map storage behind sync.RWMutex, Create / Get / List / Process
    ├── pool.go        Pool: worker goroutines, bounded queue, per-task timeouts, Submit / Add / Shutdown(ctx)
    ├── task_test.go   Checkpoint 1 tests
    ├── pool_test.go   Checkpoint 2 concurrency tests
    └── context_test.go Checkpoint 3 context / timeout / shutdown tests
```

## Design decisions (from Checkpoint 1, still valid)

- **`Processor` interface.** `Manager` depends on `Processor`, not on `TextAnalyzer`, so tests can
  plug in fake processors (`failingProcessor`, `gateProcessor`).
- **Storage is `map[ID]*Task`.** Lookup by ID is O(1). Pointers are stored because a map element
  is not addressable, so pointer methods like `Start` could not be called on `map[ID]Task` values.
- **Errors, not panics.** Expected problems are returned as errors. Each layer adds context with
  `fmt.Errorf("...: %w", err)`, callers check the cause with `errors.Is`.
- **Deterministic results.** Ties for `TopWord` are broken alphabetically, because map iteration
  order is random.

## Tests

`go test ./...` and `go test -race ./...` both pass.

Checkpoint 1 tests (`task_test.go`): creation, validation, retrieval, not found, processing results
(including Cyrillic text), states, invalid transitions (full transition table including the new
`Queued` state), independent tasks, copies, `Failed` path.

Checkpoint 2 tests (`pool_test.go`):

| Test | What it checks |
| --- | --- |
| `TestNewPool` | pool starts with the given workers/capacity; bad config is rejected |
| `TestSubmit_ReturnsWithoutWaiting` | `Submit` returns while the task is still unfinished |
| `TestPool_ProcessesManyTasksCorrectly` | 50 tasks, each gets its own correct result and `Completed` |
| `TestPool_TasksOverlap` | two tasks are inside the processor **at the same time**, on different workers |
| `TestPool_RespectsWorkerLimit` | with 3 workers exactly 3 tasks process, the rest wait as `Queued` |
| `TestSubmit_InvalidAndDuplicate` | duplicate submit, completed task, unknown ID, sync `Process` of a queued task |
| `TestSubmit_QueueFull` | `ErrQueueFull`, rejected task stays `Pending`, accepted ones complete |
| `TestManager_ConcurrentAccess` | concurrent Create/Submit/Get/List, unique IDs, correct results |
| `TestShutdown_DrainsQueueAndRejectsNew` | queued tasks finish after `Shutdown`, new ones get `ErrPoolClosed`, second `Shutdown` is safe |
| `TestSubmitAndShutdown_Concurrently` | Submit racing with Shutdown: no panic, no task lost or stuck |
| `TestPool_ProcessorErrorMarksFailed` | processor error in a worker → `Failed`, worker continues |

The overlap and limit tests use a fake `gateProcessor` that blocks inside `Process` until the test
releases it, so they prove real overlapping processing without relying on `time.Sleep`.
Timeouts in the tests are only safety nets that turn a deadlock into a failed test.

Checkpoint 3 tests (`task/context_test.go`, `httpapi/server_test.go`):

| Test | What it checks (spec item) |
| --- | --- |
| `TestCreateAndGet` | `202` + id + status + `Location`, then async processing gives the correct result (1, 3, 5, 6) |
| `TestCreate_DoesNotWaitForProcessing` | POST returns while the worker is still busy (6) |
| `TestCreate_BadRequests`, `TestCreate_BodyTooLarge` | invalid text → 422, malformed JSON variants → 400, 413; no task created (2, 5) |
| `TestGet_NotFoundAndBadID`, `TestWrongMethod` | 404, 400, 405 (4, 5) |
| `TestConcurrentRequests` | 50 parallel POSTs: unique ids, every result correct, run with `-race` (7) |
| `TestCreate_QueueFull`, `TestAdd` | `503` + `Retry-After`, rejected task removed, accepted ones complete (8) |
| `TestRequestCancel_*`, `TestProcessContext_Cancel`, `TestTextAnalyzer_RespectsCanceledContext` | request cancel does not cancel accepted task; canceled ctx stops work (9) |
| `TestPool_TaskTimeout`, `TestTaskTimeout_ShownAsFailed`, `TestFinish_LateSuccessIsNotCompleted` | timeout → `failed`, never `completed`, worker not leaked (10) |
| `TestShutdown_GracefulFinishesAcceptedTasks`, `TestGracefulShutdown` | accepted tasks finish, workers exit, new POST → 503 (11, 12) |
| `TestShutdown_DeadlineCancelsWork`, `TestShutdownTimeout` | deadline expires → `DeadlineExceeded`, tasks `canceled`, workers still exit (11) |

Blocking fake processors (`gate`, `blockingProcessor`) report when they start, so tests wait on channels,
not on `time.Sleep`. Short polling is used only to observe a final status, with a deadline as a safety net.
