package main

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	"github.com/raun6k/cronix/config"
	pb "github.com/raun6k/cronix/proto"
)

type mockSchedulerServer struct {
	pb.UnimplementedSchedulerServiceServer
	registerCalls   atomic.Int32
	heartbeatCalls  atomic.Int32
	resultCalls     atomic.Int32
	lastStartedAtMs atomic.Int64
}

func (m *mockSchedulerServer) RegisterWorker(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	m.registerCalls.Add(1)
	return &pb.RegisterResponse{Success: true, WorkerId: req.Worker.Id, Message: "ok"}, nil
}

func (m *mockSchedulerServer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	m.heartbeatCalls.Add(1)
	return &pb.HeartbeatResponse{Success: true, Message: "OK"}, nil
}

func (m *mockSchedulerServer) ReportResult(ctx context.Context, req *pb.JobResultRequest) (*pb.JobResultResponse, error) {
	m.resultCalls.Add(1)
	m.lastStartedAtMs.Store(req.StartedAtMs)
	return &pb.JobResultResponse{Accepted: true, Message: "accepted"}, nil
}

func TestWorkerFailoverToStandbyScheduler(t *testing.T) {
	// In-memory gRPC server representing scheduler-standby
	lis := bufconn.Listen(1024 * 1024)
	defer lis.Close()

	mock := &mockSchedulerServer{}
	srv := grpc.NewServer()
	pb.RegisterSchedulerServiceServer(srv, mock)
	go srv.Serve(lis)
	defer srv.Stop()

	deadAddr := "scheduler-dead:50051"
	liveAddr := "scheduler-standby:50051"

	cfg := config.Default()
	w := NewWorker("w-test", "default", "worker-1:50052", []string{deadAddr, liveAddr}, "test-worker-token", cfg, zap.NewNop())
	w.dialOpts = []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			if addr == liveAddr {
				return lis.DialContext(ctx)
			}
			return nil, errors.New("connection refused: dead scheduler")
		}),
	}

	// 1. Register should fail over from deadAddr -> liveAddr
	if err := w.register(context.Background()); err != nil {
		t.Fatalf("expected failover registration to succeed, got: %v", err)
	}
	if got := w.currentSchedulerAddr(); got != liveAddr {
		t.Fatalf("expected active scheduler %s after failover, got %s", liveAddr, got)
	}
	if mock.registerCalls.Load() != 1 {
		t.Fatalf("expected 1 register call, got %d", mock.registerCalls.Load())
	}

	// 2. Heartbeat should hit liveAddr directly
	w.sendHeartbeat(context.Background())
	if mock.heartbeatCalls.Load() != 1 {
		t.Fatalf("expected 1 heartbeat call, got %d", mock.heartbeatCalls.Load())
	}

	// 3. ReportResult should propagate StartedAtMs accurately
	startedAt := time.Now().Add(-150 * time.Millisecond).Truncate(time.Millisecond)
	w.reportResult("job-123", 1, startedAt, nil)
	if mock.resultCalls.Load() != 1 {
		t.Fatalf("expected 1 result call, got %d", mock.resultCalls.Load())
	}
	if got := mock.lastStartedAtMs.Load(); got != startedAt.UnixMilli() {
		t.Fatalf("expected started_at_ms=%d, got %d", startedAt.UnixMilli(), got)
	}
}

func TestParseSchedulerAddrs(t *testing.T) {
	addrs := parseSchedulerAddrs(" scheduler:50051 , scheduler-standby:50051 , ")
	if len(addrs) != 2 || addrs[0] != "scheduler:50051" || addrs[1] != "scheduler-standby:50051" {
		t.Fatalf("unexpected parsed addrs: %v", addrs)
	}
}
