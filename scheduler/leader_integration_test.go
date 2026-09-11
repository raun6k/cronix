//go:build integration

package main

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"

	"github.com/raun6k/cronix/internal/db"
)

func TestLeaderElectionAndFailover(t *testing.T) {
	ctx := context.Background()

	schemaPath, err := filepath.Abs("../internal/db/schema.sql")
	if err != nil {
		t.Fatalf("resolve schema.sql: %v", err)
	}

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("leader_test"),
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
		t.Fatalf("start postgres container: %v", err)
	}
	defer func() { _ = pgContainer.Terminate(ctx) }()

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}

	db1, err := db.New(ctx, connStr)
	if err != nil {
		t.Fatalf("db1 connect: %v", err)
	}
	defer db1.Close()

	db2, err := db.New(ctx, connStr)
	if err != nil {
		t.Fatalf("db2 connect: %v", err)
	}
	defer db2.Close()

	var promoted1, promoted2 atomic.Int32
	ctx1, cancel1 := context.WithCancel(ctx)
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()

	e1 := NewLeaderElector(db1.Pool, zap.NewNop(), 200*time.Millisecond,
		func() { promoted1.Add(1) },
		func() {},
	)
	e2 := NewLeaderElector(db2.Pool, zap.NewNop(), 200*time.Millisecond,
		func() { promoted2.Add(1) },
		func() {},
	)

	go e1.Run(ctx1)
	// Give e1 a moment to grab the lock first
	time.Sleep(300 * time.Millisecond)
	go e2.Run(ctx2)
	time.Sleep(400 * time.Millisecond)

	if !e1.IsLeader() || e2.IsLeader() {
		t.Fatalf("expected strictly e1=leader, e2=standby; got e1=%v e2=%v", e1.IsLeader(), e2.IsLeader())
	}

	// Simulate leader shutdown/crash -> e1 releases advisory lock
	failoverStart := time.Now()
	cancel1()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if e2.IsLeader() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if !e2.IsLeader() {
		t.Fatalf("expected e2 to be promoted after e1 stopped, but e2.IsLeader() is still false")
	}
	t.Logf("standby promoted in %v (promoted2=%d)", time.Since(failoverStart), promoted2.Load())
}
