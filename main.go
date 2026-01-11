package main

import (
	"context"
	"fmt"
	"os/exec"
	"sync"
	"time"
)

/* ---------- STATE MACHINE ---------- */

type JobState int

const (
	StatePending JobState = iota
	StateRunning
	StateRetrying
	StateCompleted
	StateFailed
)

func (s JobState) String() string {
	switch s {
	case StatePending:
		return "PENDING"
	case StateRunning:
		return "RUNNING"
	case StateRetrying:
		return "RETRYING"
	case StateCompleted:
		return "COMPLETED"
	case StateFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

type JobMetadata struct {
	ID           string
	State        JobState
	AttemptCount int
	MaxRetries   int
	LastError    error
}

func IsValidTransition(from, to JobState) bool {
	switch from {
	case StatePending:
		return to == StateRunning
	case StateRunning:
		return to == StateCompleted || to == StateRetrying
	case StateRetrying:
		return to == StateRunning || to == StateFailed
	case StateCompleted, StateFailed:
		return false
	default:
		return false
	}
}

func TransitionJobState(job *JobMetadata, next JobState, err error) error {
	if !IsValidTransition(job.State, next) {
		return fmt.Errorf("invalid transition: %s → %s", job.State, next)
	}

	if next == StateRetrying {
		job.AttemptCount++
		job.LastError = err

		if job.AttemptCount >= job.MaxRetries {
			job.State = StateFailed
			return nil
		}
	}

	job.State = next
	job.LastError = err
	return nil
}

/* ---------- EXECUTION ---------- */

type Job struct {
	ID      string
	Command []string
	Timeout time.Duration
}

type JobResult struct {
	JobID   string
	Err     error
}

func Worker(
	ctx context.Context,
	jobs <-chan Job,
	results chan<- JobResult,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return

		case job, ok := <-jobs:
			if !ok {
				return
			}

			jobCtx, cancel := context.WithTimeout(ctx, job.Timeout)
			cmd := exec.CommandContext(jobCtx, job.Command[0], job.Command[1:]...)
			err := cmd.Run()
			cancel()

			results <- JobResult{
				JobID: job.ID,
				Err:   err,
			}
		}
	}
}

/* ---------- DISPATCHER ---------- */

func main() {
	ctx := context.Background()

	jobsChan := make(chan Job)
	resultsChan := make(chan JobResult)

	jobStore := map[string]*JobMetadata{}
	jobDefs := map[string]Job{}

	// Define a job that fails twice then succeeds
	jobDefs["job-1"] = Job{
		ID:      "job-1",
		Command: []string{"bash", "-c", "sleep 1 && exit 1"},
		Timeout: 2 * time.Second,
	}

	jobStore["job-1"] = &JobMetadata{
		ID:         "job-1",
		State:      StatePending,
		MaxRetries: 3,
	}

	var wg sync.WaitGroup
	workerCount := 2

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go Worker(ctx, jobsChan, resultsChan, &wg)
	}

	// Initial dispatch
	_ = TransitionJobState(jobStore["job-1"], StateRunning, nil)
	jobsChan <- jobDefs["job-1"]

	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	for res := range resultsChan {
		meta := jobStore[res.JobID]

		if res.Err == nil {
			_ = TransitionJobState(meta, StateCompleted, nil)
			fmt.Printf("%s → %s\n", res.JobID, meta.State)
			close(jobsChan)
			return
		}

		_ = TransitionJobState(meta, StateRetrying, res.Err)
		fmt.Printf("%s failed (%d), state=%s\n",
			res.JobID, meta.AttemptCount, meta.State)

		if meta.State != StateFailed {
			_ = TransitionJobState(meta, StateRunning, nil)
			jobsChan <- jobDefs[res.JobID]
		} else {
			fmt.Printf("%s permanently failed\n", res.JobID)
			close(jobsChan)
			return
		}
	}
}
