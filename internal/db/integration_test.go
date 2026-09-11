//go:build integration

package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/raun6k/cronix/internal/models"
)

func setupTestDB(t *testing.T) (*DB, func()) {
	t.Helper()
	ctx := context.Background()

	schemaPath, err := filepath.Abs("schema.sql")
	if err != nil {
		t.Fatalf("failed to resolve schema.sql: %v", err)
	}
	if _, err := os.Stat(schemaPath); err != nil {
		t.Fatalf("schema.sql not found at %s: %v", schemaPath, err)
	}

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("scheduler_test"),
		postgres.WithUsername("scheduler"),
		postgres.WithPassword("testpass"),
		postgres.WithInitScripts(schemaPath),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("failed to start postgres container: %v", err)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		t.Fatalf("failed to get connection string: %v", err)
	}

	database, err := New(ctx, connStr)
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		t.Fatalf("failed to connect to test database: %v", err)
	}

	cleanup := func() {
		database.Close()
		_ = pgContainer.Terminate(ctx)
	}
	return database, cleanup
}

func TestConcurrentJobClaiming(t *testing.T) {
	database, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()
	jobStore := NewJobStore(database)
	workerStore := NewWorkerStore(database)

	const numWorkers = 25
	const numJobs = 100

	for i := 0; i < numWorkers; i++ {
		_, err := workerStore.RegisterWorker(ctx, &models.Worker{
			ID:       fmt.Sprintf("worker-%02d", i),
			TenantID: "default",
			Address:  fmt.Sprintf("worker-%02d:50052", i),
			MaxJobs:  10,
			CPUSlots: 4,
			MemoryMB: 512,
			Version:  "1.0.0",
		})
		if err != nil {
			t.Fatalf("register worker %d: %v", i, err)
		}
	}

	priorities := []models.JobPriority{models.JobPriorityLow, models.JobPriorityMedium, models.JobPriorityHigh}
	for i := 0; i < numJobs; i++ {
		_, err := jobStore.CreateJob(ctx, &models.Job{
			RequestID:  fmt.Sprintf("claim-test-%d", i),
			TenantID:   "default",
			Priority:   priorities[i%len(priorities)],
			Payload:    `{"type":"shell","command":"echo ok"}`,
			MaxRetries: 3,
			RunTimeout: 30 * time.Second,
		})
		if err != nil {
			t.Fatalf("create job %d: %v", i, err)
		}
	}

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		claimedBy = make(map[string]string)
		dupCount  int
	)

	for i := 0; i < numWorkers; i++ {
		workerID := fmt.Sprintf("worker-%02d", i)
		wg.Add(1)
		go func(wid string) {
			defer wg.Done()
			for {
				job, err := jobStore.ClaimNextJob(ctx, wid, 30*time.Second)
				if err != nil {
					t.Errorf("worker %s ClaimNextJob error: %v", wid, err)
					return
				}
				if job == nil {
					return
				}
				mu.Lock()
				if prev, exists := claimedBy[job.ID]; exists {
					dupCount++
					t.Errorf("DUPLICATE CLAIM: job %s claimed by both %s and %s", job.ID, prev, wid)
				}
				claimedBy[job.ID] = wid
				mu.Unlock()
			}
		}(workerID)
	}
	wg.Wait()

	if dupCount != 0 {
		t.Fatalf("expected 0 duplicate claims, got %d", dupCount)
	}
	if len(claimedBy) != numJobs {
		t.Fatalf("expected all %d jobs claimed, got %d", numJobs, len(claimedBy))
	}
}

func TestLeaseExpirationAndFencing(t *testing.T) {
	database, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()
	jobStore := NewJobStore(database)
	workerStore := NewWorkerStore(database)

	for _, wid := range []string{"worker-a", "worker-b"} {
		if _, err := workerStore.RegisterWorker(ctx, &models.Worker{
			ID: wid, TenantID: "default", Address: wid + ":50052", MaxJobs: 10, CPUSlots: 4, MemoryMB: 512, Version: "1.0.0",
		}); err != nil {
			t.Fatalf("register %s: %v", wid, err)
		}
	}

	created, err := jobStore.CreateJob(ctx, &models.Job{
		RequestID:  "lease-fence-" + uuid.NewString(),
		TenantID:   "default",
		Priority:   models.JobPriorityHigh,
		Payload:    `{"type":"sleep","duration_ms":1000}`,
		MaxRetries: 3,
		RunTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Worker A claims with a short 1s lease (lease_version = 1)
	claim1, err := jobStore.ClaimNextJob(ctx, "worker-a", 1*time.Second)
	if err != nil || claim1 == nil {
		t.Fatalf("worker-a claim failed: %v", err)
	}
	if claim1.ID != created.ID || claim1.LeaseVersion != 1 {
		t.Fatalf("unexpected first claim: id=%s version=%d", claim1.ID, claim1.LeaseVersion)
	}

	// Wait for lease to expire and run reconciler
	time.Sleep(1500 * time.Millisecond)
	reclaimed, err := jobStore.ReclaimExpiredJobs(ctx)
	if err != nil {
		t.Fatalf("reclaim expired jobs: %v", err)
	}
	if reclaimed != 1 {
		t.Fatalf("expected 1 reclaimed job, got %d", reclaimed)
	}

	// Worker B claims the reclaimed job (lease_version = 2)
	claim2, err := jobStore.ClaimNextJob(ctx, "worker-b", 30*time.Second)
	if err != nil || claim2 == nil {
		t.Fatalf("worker-b claim failed: %v", err)
	}
	if claim2.ID != created.ID || claim2.LeaseVersion != 2 {
		t.Fatalf("expected lease_version=2 on reclaim, got %d", claim2.LeaseVersion)
	}

	// Worker A (zombie) attempts stale completion and stale failure with lease_version=1 — BOTH MUST BE REJECTED
	now := time.Now()
	if _, err := jobStore.CompleteJob(ctx, created.ID, "worker-a", 1, &now); err == nil {
		t.Fatalf("expected stale CompleteJob(v1) from worker-a to be rejected")
	}
	if _, err := jobStore.FailJob(ctx, created.ID, "worker-a", "stale error", 1, time.Second, 5*time.Second, &now); err == nil {
		t.Fatalf("expected stale FailJob(v1) from worker-a to be rejected")
	}

	// Worker B completes with lease_version=2 — MUST SUCCEED
	completed, err := jobStore.CompleteJob(ctx, created.ID, "worker-b", 2, &now)
	if err != nil {
		t.Fatalf("expected valid CompleteJob(v2) from worker-b to succeed: %v", err)
	}
	if completed.Status != models.JobStatusSucceeded || completed.StartedAt == nil || completed.CompletedAt == nil {
		t.Fatalf("unexpected completed job state: %+v", completed)
	}

	// Assert strictly 1 SUCCEEDED transition in audit log
	var succeededTransitions int
	err = database.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM job_transitions WHERE job_id = $1 AND to_state = 'SUCCEEDED'`,
		created.ID,
	).Scan(&succeededTransitions)
	if err != nil {
		t.Fatalf("query transitions: %v", err)
	}
	if succeededTransitions != 1 {
		t.Fatalf("expected exactly 1 SUCCEEDED transition, got %d", succeededTransitions)
	}
}

func TestCreateJobIdempotency(t *testing.T) {
	database, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()
	jobStore := NewJobStore(database)
	reqID := "idempotent-" + uuid.NewString()

	const racers = 10
	ids := make([]string, racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			job, err := jobStore.CreateJob(ctx, &models.Job{
				RequestID:  reqID,
				TenantID:   "default",
				Priority:   models.JobPriorityMedium,
				Payload:    `{"type":"shell","command":"echo hi"}`,
				MaxRetries: 3,
				RunTimeout: 30 * time.Second,
			})
			if err != nil {
				t.Errorf("CreateJob racer %d failed: %v", idx, err)
				return
			}
			ids[idx] = job.ID
		}(i)
	}
	wg.Wait()

	for i := 1; i < racers; i++ {
		if ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("expected all racers to receive same job ID %q, got %v", ids[0], ids)
		}
	}
}

func TestRetryBackoffDeadLetterAndReplay(t *testing.T) {
	database, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()
	jobStore := NewJobStore(database)

	created, err := jobStore.CreateJob(ctx, &models.Job{
		RequestID:  "dlq-replay-" + uuid.NewString(),
		TenantID:   "tenant-alpha",
		Priority:   models.JobPriorityHigh,
		Payload:    `{"type":"fail","message":"boom"}`,
		MaxRetries: 2,
		RunTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Attempt 1 fails -> stays PENDING with retry_after
	c1, err := jobStore.ClaimNextJob(ctx, "worker-1", 30*time.Second)
	if err != nil || c1 == nil {
		t.Fatalf("claim 1 failed: %v", err)
	}
	now := time.Now()
	f1, err := jobStore.FailJob(ctx, created.ID, "worker-1", "attempt 1 failed", c1.LeaseVersion, 1*time.Second, 2*time.Second, &now)
	if err != nil {
		t.Fatalf("fail 1: %v", err)
	}
	if f1.Status != models.JobStatusPending || f1.RetryCount != 1 {
		t.Fatalf("expected PENDING with retry_count=1, got status=%s retries=%d", f1.Status, f1.RetryCount)
	}

	// Clear retry_after so we can immediately test attempt 2 -> DEAD_LETTER
	if _, err := database.Pool.Exec(ctx, `UPDATE jobs SET retry_after = NOW() - INTERVAL '1 second' WHERE id = $1`, created.ID); err != nil {
		t.Fatalf("clear retry_after: %v", err)
	}

	c2, err := jobStore.ClaimNextJob(ctx, "worker-1", 30*time.Second)
	if err != nil || c2 == nil {
		t.Fatalf("claim 2 failed: %v", err)
	}
	f2, err := jobStore.FailJob(ctx, created.ID, "worker-1", "attempt 2 failed", c2.LeaseVersion, 1*time.Second, 2*time.Second, &now)
	if err != nil {
		t.Fatalf("fail 2: %v", err)
	}
	if f2.Status != models.JobStatusDeadLetter || f2.RetryCount != 2 {
		t.Fatalf("expected DEAD_LETTER with retry_count=2, got status=%s retries=%d", f2.Status, f2.RetryCount)
	}

	// Cross-tenant replay MUST fail
	if _, err := jobStore.ReplayJob(ctx, created.ID, "tenant-other"); err == nil {
		t.Fatalf("expected cross-tenant ReplayJob to fail")
	}

	// Same-tenant replay MUST succeed and reset retry_count=0, status=PENDING
	replayed, err := jobStore.ReplayJob(ctx, created.ID, "tenant-alpha")
	if err != nil {
		t.Fatalf("ReplayJob failed: %v", err)
	}
	if replayed.Status != models.JobStatusPending || replayed.RetryCount != 0 || replayed.LastError != "" {
		t.Fatalf("unexpected replayed job state: %+v", replayed)
	}

	// Replayed job can be claimed and completed cleanly
	c3, err := jobStore.ClaimNextJob(ctx, "worker-2", 30*time.Second)
	if err != nil || c3 == nil || c3.ID != created.ID {
		t.Fatalf("expected to claim replayed job, got %+v err=%v", c3, err)
	}
	if _, err := jobStore.CompleteJob(ctx, created.ID, "worker-2", c3.LeaseVersion, &now); err != nil {
		t.Fatalf("complete replayed job: %v", err)
	}

	// Verify batch ReplayDeadLetterJobs works for a tenant
	dlq2, err := jobStore.CreateJob(ctx, &models.Job{
		RequestID:  "dlq-batch-" + uuid.NewString(),
		TenantID:   "tenant-alpha",
		Priority:   models.JobPriorityMedium,
		Payload:    `{"type":"fail","message":"boom"}`,
		MaxRetries: 1,
		RunTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("create batch dlq job: %v", err)
	}
	cb, err := jobStore.ClaimNextJob(ctx, "worker-1", 30*time.Second)
	if err != nil || cb == nil {
		t.Fatalf("claim batch dlq job: %v", err)
	}
	if _, err := jobStore.FailJob(ctx, dlq2.ID, "worker-1", "fatal", cb.LeaseVersion, time.Second, time.Second, &now); err != nil {
		t.Fatalf("fail batch dlq job: %v", err)
	}
	ids, err := jobStore.ReplayDeadLetterJobs(ctx, "tenant-alpha", 10)
	if err != nil || len(ids) != 1 || ids[0] != dlq2.ID {
		t.Fatalf("expected batch replay to return [%s], got %v err=%v", dlq2.ID, ids, err)
	}
}
