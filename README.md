# Stateful Job Executor

## Architecture 

There are three strictly separated roles in this system. This separation is critical for stability and testability.

### 1. Dispatcher (Central Brain)
*   **Role**: Orchestrator of the entire system.
*   **Responsibilities**:
    *   Maintains the "Source of Truth" for all jobs (`JobMetadata`).
    *   Manages the State Machine (decides what state comes next).
    *   Handles retry policies (exponential backoff could go here).
    *   Re-enqueues jobs into the `jobsChan`.
*   **Key Characteristic**: Only the Dispatcher is allowed to mutate the state of a job.

### 2. Workers (Dumb Executors)
*   **Role**: Stateless execution units.
*   **Responsibilities**:
    *   Receive a `Job` (immutable definition) from the queue.
    *   Execute the command with a timeout.
    *   Return a `JobResult` (ID + Error) to the results channel.
*   **Key Characteristic**: Workers **never** know about the job's history, retry count, or state. They just run what they are told.

### 3. Job Store (In-memory, for now)
*   **Role**: Persistence layer.
*   **Responsibilities**: Thread-safe access to job state.
*   **Current Implementation**: `map[string]*JobMetadata` protected by a `sync.Mutex`.

---

## State Machine

The system enforces a strict unidirectional state flow. A job cannot randomly jump states (e.g., from `Pending` directly to `Failed` without running).

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running : Dispatch
    Running --> Completed : Success
    Running --> Retrying : Failure
    Retrying --> Running : Retry < MaxRetries
    Retrying --> Failed : Retry >= MaxRetries
    Completed --> [*]
    Failed --> [*]
```

### Valid Transitions
| From | To | Condition |
| :--- | :--- | :--- |
| `Pending` | `Running` | Worker picks up the job |
| `Running` | `Completed` | Command returns exit code 0 |
| `Running` | `Retrying` | Command fails (non-zero exit or timeout) |
| `Retrying` | `Running` | Re-queued by Dispatcher |
| `Retrying` | `Failed` | Max retries reached |

---

## Data Models: Definition vs. State

The system distinguishes between what a job *is* and *how it is doing*.

### `Job` (Immutable Definition)
this is the "blueprint" of work.
```go
type Job struct {
    ID      string
    Command []string
    Timeout time.Duration
}
```

### `JobMetadata` (Mutable State)
This is the "status" of the work.
```go
type JobMetadata struct {
    ID           string
    State        JobState
    AttemptCount int
    MaxRetries   int
    LastError    error
}
```

**Why separate them?** 
This allows us to have efficient workers that don't need to lock the entire state just to know what command to run. Passed by value to workers.

---

## Execution Flow 

The application uses a **Fan-Out / Fan-In** concurrency pattern.

1.  **Bootstrap**: `main()` initializes the `JobStore` and starts N `Worker` goroutines.
2.  **Dispatch**: Dispatcher pushes a `Job` to `jobsChan`.
3.  **Execution** (Fan-Out): An available Worker pulls the job.
4.  **Reporting** (Fan-In): Worker pushes `JobResult` to `resultsChan`.
5.  **Decision**: Dispatcher reads result:
    *   **Success**: Updates state to `Completed`.
    *   **Failure**: Checks `AttemptCount < MaxRetries`.
        *   If true: Updates to `Retrying`, then re-enqueues to `jobsChan` (transitions back to `Running`).
        *   If false: Updates to `Failed`.

---

## Future Improvements: Persistence Abstraction

### The Problem with the Current Approach
Currently, the code uses a raw map:
```go
jobStore := map[string]*JobMetadata{}
```
This couples the **business logic** (Dispatcher) with the **storage implementation** (Go Map). 
*   **Concurrency Risks**: We are manually managing locks in the business logic layer.
*   **Vendor Lock-in**: We cannot easily switch to Redis or Postgres.
*   **Testing**: We cannot mock the store to test the Dispatcher's retry logic purely.

### The Solution: Storage Interface
We usually define an interface to decouple "WHAT" we need from "HOW" it is stored.

```go
type JobStore interface {
    Get(id string) (*JobMetadata, error)
    Save(job *JobMetadata) error
}
```

### Roadmap
1.  **Refactor**: Create the `JobStore` interface.
2.  **Implement**: specific implementations for specific use cases.
    *   `NewInMemoryJobStore()` -> for local dev and testing.
    *   `NewDynamoDBJobStore()` -> for production AWS deployment.
    *   `NewRedisJobStore()` -> for fast, distributed locking support.

This change requires **zero** modifications to the Worker or State Machine logic. This is the definition of clean architecture.

## How to Run

```bash
go run main.go
```
Expected output:
```text
job-1 failed (1), state=RETRYING
job-1 failed (2), state=RETRYING
job-1 → COMPLETED
```
*(The sample job is hardcoded to fail twice then succeed, demonstrating the retry logic).*
