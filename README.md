# golang-sis — Text Analysis Task Processor

SIS project for **Golang Application Development (KBTU, Fall 2026)**.

- **Checkpoint 1 — Core Go:** create, validate, store and process text-analysis tasks in memory.
- **Checkpoint 2 — Concurrent Processing (this version):** tasks are submitted to a bounded queue
  and processed by a pool of worker goroutines. All Checkpoint 1 functionality still works.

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

Requires **Go 1.27**.

```bash
go run .                # demo: starts the pool, submits tasks, shuts down, prints results
go test ./...           # unit tests
go test -race ./...     # same tests with the race detector
go vet ./...
gofmt -l .              # prints nothing when the code is formatted
```

## How tasks are created and submitted

```go
m := task.NewManager(task.TextAnalyzer{})
pool, _ := task.NewPool(m, 3, 5)   // 3 workers, queue capacity 5

t, err := m.Create("Go is fast")   // validated and stored as Pending
err = pool.Submit(t.ID)            // returns immediately, task becomes Queued
got, _ := m.Get(t.ID)              // can be read at any time, even while workers run
pool.Shutdown()                    // stop accepting, finish queued tasks, wait for workers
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

- **Worker pool.** `NewPool` starts a fixed number of worker goroutines (`3` in the demo,
  at least 2 in the tests). Each worker runs `for id := range queue { ... }`, so it stays alive
  and takes the next task after finishing one. Tasks finish in any order.
- **Bounded queue.** The queue is a buffered channel `chan ID` with a fixed capacity (`5` in the demo).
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
   └──queue full──────┘                    └──error──> Failed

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
| Completed, Failed | — (final states) | — |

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

`Shutdown()`:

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
├── main.go            demo program
└── task/
    ├── errors.go      sentinel errors (ErrInvalidInput, ErrTaskNotFound, ErrInvalidTransition,
    │                  ErrQueueFull, ErrPoolClosed, ErrInvalidConfig)
    ├── task.go        Task, Status, lifecycle methods Enqueue / Unqueue / Start / Complete / Fail
    ├── analyzer.go    Processor interface, TextAnalyzer, TextStats
    ├── manager.go     Manager: map storage behind sync.RWMutex, Create / Get / List / Process
    ├── pool.go        Pool: worker goroutines, bounded queue, Submit / Shutdown
    ├── task_test.go   Checkpoint 1 tests
    └── pool_test.go   Checkpoint 2 concurrency tests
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
