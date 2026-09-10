package main

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/raun6k/cronix/config"
	pb "github.com/raun6k/cronix/proto"
)

// Worker is a node that executes jobs assigned by the scheduler
type Worker struct {
	pb.UnimplementedWorkerServiceServer
	id             string
	tenantID       string
	address        string
	schedulerAddrs []string
	activeSchedIdx int
	schedMu        sync.RWMutex
	workerToken    string
	cfg            *config.Config
	log            *zap.Logger
	dialOpts       []grpc.DialOption // optional extra dial options (e.g. bufconn in tests)
	mu             sync.Mutex
	activeJobs     map[string]*runningJob // jobID → running job
	cancelFuncs    map[string]context.CancelFunc
}

// runningJob tracks a job currently being executed
type runningJob struct {
	jobID        string
	leaseVersion int32
	startedAt    time.Time
}

// parseSchedulerAddrs splits a comma-separated address list, trimming whitespace.
func parseSchedulerAddrs(raw string) []string {
	var addrs []string
	for _, part := range strings.Split(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	return addrs
}

// NewWorker creates a new worker instance supporting one or more scheduler addresses for HA failover.
func NewWorker(id, tenantID, address string, schedulerAddrs []string, workerToken string, cfg *config.Config, log *zap.Logger) *Worker {
	if len(schedulerAddrs) == 0 {
		schedulerAddrs = []string{fmt.Sprintf("localhost:%d", cfg.SchedulerPort)}
	}
	return &Worker{
		id:             id,
		tenantID:       tenantID,
		address:        address,
		schedulerAddrs: schedulerAddrs,
		workerToken:    workerToken,
		cfg:            cfg,
		log:            log,
		activeJobs:     make(map[string]*runningJob),
		cancelFuncs:    make(map[string]context.CancelFunc),
	}
}

// currentSchedulerAddr returns the currently active scheduler endpoint.
func (w *Worker) currentSchedulerAddr() string {
	w.schedMu.RLock()
	defer w.schedMu.RUnlock()
	return w.schedulerAddrs[w.activeSchedIdx]
}

// authCtx attaches the worker auth token to an outgoing gRPC context
func (w *Worker) authCtx(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+w.workerToken)
}

// workerAuthInterceptor validates that incoming RPCs (from the scheduler) carry the correct token.
func workerAuthInterceptor(workerToken string) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Errorf(codes.Unauthenticated, "missing metadata")
		}

		tokens := md.Get("authorization")
		if len(tokens) == 0 {
			return nil, status.Errorf(codes.Unauthenticated, "missing authorization token")
		}

		token := tokens[0]
		if len(token) > 7 && token[:7] == "Bearer " {
			token = token[7:]
		}

		if subtle.ConstantTimeCompare([]byte(token), []byte(workerToken)) != 1 {
			return nil, status.Errorf(codes.PermissionDenied, "invalid token")
		}

		return handler(ctx, req)
	}
}

// ─────────────────────────────────────────
// Scheduler-facing RPC handlers
// ─────────────────────────────────────────

// DispatchJob is called BY the scheduler to assign a job to this worker
func (w *Worker) DispatchJob(ctx context.Context, req *pb.DispatchRequest) (*pb.DispatchResponse, error) {
	job := req.Job

	w.log.Info("job dispatched to worker",
		zap.String("job_id", job.Id),
		zap.String("priority", job.Priority),
		zap.Int("lease_version", int(req.LeaseVersion)),
	)

	// Check capacity
	w.mu.Lock()
	if len(w.activeJobs) >= w.cfg.WorkerMaxJobs {
		w.mu.Unlock()
		return &pb.DispatchResponse{
			Accepted: false,
			Message:  "worker at capacity",
		}, nil
	}

	// Track the job
	jobCtx, cancel := context.WithTimeout(
		context.Background(),
		time.Duration(job.RunTimeoutMs)*time.Millisecond,
	)

	w.activeJobs[job.Id] = &runningJob{
		jobID:        job.Id,
		leaseVersion: req.LeaseVersion,
		startedAt:    time.Now(),
	}
	w.cancelFuncs[job.Id] = cancel
	w.mu.Unlock()

	// Execute job in background
	go w.executeJob(jobCtx, job, req.LeaseVersion)

	return &pb.DispatchResponse{Accepted: true, Message: "accepted"}, nil
}

// CancelJob is called BY the scheduler to cancel a running job
func (w *Worker) CancelJob(ctx context.Context, req *pb.CancelJobRequest) (*pb.CancelJobResponse, error) {
	w.mu.Lock()
	cancel, exists := w.cancelFuncs[req.JobId]
	if !exists {
		w.mu.Unlock()
		return &pb.CancelJobResponse{
			Success: false,
			Message: "job not found on this worker",
		}, nil
	}

	// Cancel the job's context — this stops execution
	cancel()
	delete(w.activeJobs, req.JobId)
	delete(w.cancelFuncs, req.JobId)
	w.mu.Unlock()

	w.log.Info("job cancelled by scheduler", zap.String("job_id", req.JobId))

	return &pb.CancelJobResponse{Success: true, Message: "cancelled"}, nil
}

// ─────────────────────────────────────────
// Job execution
// ─────────────────────────────────────────

// executeJob runs a job and reports the result back to the scheduler
func (w *Worker) executeJob(ctx context.Context, job *pb.Job, leaseVersion int32) {
	defer func() {
		w.mu.Lock()
		delete(w.activeJobs, job.Id)
		delete(w.cancelFuncs, job.Id)
		w.mu.Unlock()
	}()

	// Start lease renewal in background
	renewCtx, cancelRenew := context.WithCancel(ctx)
	defer cancelRenew()
	go w.renewLease(renewCtx, job.Id, leaseVersion)

	w.log.Info("executing job",
		zap.String("job_id", job.Id),
		zap.String("payload", job.Payload),
	)

	// Record exact execution start timestamp for scheduling drift measurement
	execStart := time.Now()

	// Execute the actual job payload
	err := w.runJob(ctx, job)

	// Report result back to scheduler
	w.reportResult(job.Id, leaseVersion, execStart, err)
}

// runJob parses the job payload and executes real work
func (w *Worker) runJob(ctx context.Context, job *pb.Job) error {
	return w.executePayload(ctx, job.Payload)
}

// drain notifies the scheduler that this worker is shutting down
// so no new jobs get dispatched to it.
func (w *Worker) drain(ctx context.Context) {
	w.mu.Lock()
	activeCount := int32(len(w.activeJobs))
	w.mu.Unlock()

	err := w.callScheduler(ctx, 3*time.Second, func(rpcCtx context.Context, client pb.SchedulerServiceClient) error {
		_, err := client.Heartbeat(rpcCtx, &pb.HeartbeatRequest{
			WorkerId:   w.id,
			ActiveJobs: activeCount,
			Status:     "DRAINING",
		})
		return err
	})
	if err != nil {
		w.log.Error("drain: failed to notify scheduler", zap.Error(err))
	} else {
		w.log.Info("drain: scheduler notified — worker marked as DRAINING")
	}
}

// ─────────────────────────────────────────
// Scheduler communication (with HA failover)
// ─────────────────────────────────────────

// dialScheduler creates a gRPC connection to a specific scheduler address.
func (w *Worker) dialScheduler(addr string) (pb.SchedulerServiceClient, *grpc.ClientConn, error) {
	var transportCreds grpc.DialOption
	if w.cfg.TLSEnabled {
		tlsCreds, err := credentials.NewClientTLSFromFile(w.cfg.TLSCertFile, "")
		if err != nil {
			return nil, nil, fmt.Errorf("failed to load TLS credentials: %w", err)
		}
		transportCreds = grpc.WithTransportCredentials(tlsCreds)
	} else {
		transportCreds = grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	opts := append([]grpc.DialOption{transportCreds}, w.dialOpts...)
	target := "dns:///" + addr
	if len(w.dialOpts) > 0 {
		target = "passthrough:///" + addr
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to scheduler %s: %w", addr, err)
	}
	return pb.NewSchedulerServiceClient(conn), conn, nil
}

// callScheduler executes fn against the active scheduler endpoint, automatically
// failing over across all configured schedulerAddrs on transport/RPC errors.
func (w *Worker) callScheduler(ctx context.Context, rpcTimeout time.Duration, fn func(context.Context, pb.SchedulerServiceClient) error) error {
	w.schedMu.RLock()
	startIdx := w.activeSchedIdx
	n := len(w.schedulerAddrs)
	addrs := make([]string, n)
	copy(addrs, w.schedulerAddrs)
	w.schedMu.RUnlock()

	var lastErr error
	for i := 0; i < n; i++ {
		idx := (startIdx + i) % n
		addr := addrs[idx]

		client, conn, err := w.dialScheduler(addr)
		if err != nil {
			lastErr = err
			continue
		}

		rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		err = fn(w.authCtx(rpcCtx), client)
		cancel()
		conn.Close()

		if err == nil {
			if idx != startIdx {
				w.schedMu.Lock()
				w.activeSchedIdx = idx
				w.schedMu.Unlock()
				w.log.Info("failed over to healthy scheduler", zap.String("scheduler", addr))
			}
			return nil
		}

		lastErr = err
		if n > 1 {
			w.log.Warn("scheduler RPC failed — trying next endpoint",
				zap.String("scheduler", addr),
				zap.Error(err),
			)
		}
	}

	return lastErr
}

// register sends this worker's info to the scheduler
func (w *Worker) register(ctx context.Context) error {
	var resp *pb.RegisterResponse
	err := w.callScheduler(ctx, 5*time.Second, func(rpcCtx context.Context, client pb.SchedulerServiceClient) error {
		var rpcErr error
		resp, rpcErr = client.RegisterWorker(rpcCtx, &pb.RegisterRequest{
			Worker: &pb.Worker{
				Id:       w.id,
				TenantId: w.tenantID,
				Address:  w.address,
				MaxJobs:  int32(w.cfg.WorkerMaxJobs),
				CpuSlots: 4,
				MemoryMb: 512,
				Version:  "1.0.0",
			},
		})
		return rpcErr
	})

	if err != nil || resp == nil || !resp.Success {
		return fmt.Errorf("registration failed: %v", err)
	}

	w.log.Info("registered with scheduler",
		zap.String("worker_id", w.id),
		zap.String("scheduler", w.currentSchedulerAddr()),
		zap.Int("max_jobs", w.cfg.WorkerMaxJobs),
	)
	return nil
}

// startHeartbeat sends heartbeats to the scheduler on an interval
func (w *Worker) startHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sendHeartbeat(ctx)
		}
	}
}

// sendHeartbeat pings the scheduler with current status
func (w *Worker) sendHeartbeat(ctx context.Context) {
	w.mu.Lock()
	activeCount := int32(len(w.activeJobs))
	w.mu.Unlock()

	var resp *pb.HeartbeatResponse
	err := w.callScheduler(ctx, 3*time.Second, func(rpcCtx context.Context, client pb.SchedulerServiceClient) error {
		var rpcErr error
		resp, rpcErr = client.Heartbeat(rpcCtx, &pb.HeartbeatRequest{
			WorkerId:   w.id,
			ActiveJobs: activeCount,
			Status:     "ACTIVE",
		})
		return rpcErr
	})

	if err != nil {
		w.log.Error("heartbeat error across all schedulers", zap.Error(err))
		return
	}

	// Scheduler told us to re-register — we were marked dead
	if resp != nil && !resp.Success && resp.Message == "RE_REGISTER" {
		w.log.Warn("scheduler marked us dead — re-registering")
		if err := w.register(ctx); err != nil {
			w.log.Error("re-registration failed", zap.Error(err))
		}
	}
}

// renewLease keeps a job's lease alive while it's running
func (w *Worker) renewLease(ctx context.Context, jobID string, leaseVersion int32) {
	ticker := time.NewTicker(w.cfg.LeaseRenewAt)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var resp *pb.LeaseRenewResponse
			err := w.callScheduler(ctx, 3*time.Second, func(rpcCtx context.Context, client pb.SchedulerServiceClient) error {
				var rpcErr error
				resp, rpcErr = client.RenewLease(rpcCtx, &pb.LeaseRenewRequest{
					JobId:        jobID,
					WorkerId:     w.id,
					LeaseVersion: leaseVersion,
				})
				return rpcErr
			})

			if err != nil {
				w.log.Error("lease renewal failed across all schedulers",
					zap.String("job_id", jobID),
					zap.Error(err),
				)
				continue
			}

			if resp == nil || !resp.Success {
				w.log.Warn("lease renewal rejected — job may have been reassigned",
					zap.String("job_id", jobID),
				)
				return
			}
		}
	}
}

// reportResult sends the final job outcome to the scheduler with bounded retry and failover.
func (w *Worker) reportResult(jobID string, leaseVersion int32, startedAt time.Time, jobErr error) {
	req := &pb.JobResultRequest{
		JobId:        jobID,
		WorkerId:     w.id,
		LeaseVersion: leaseVersion,
		Success:      jobErr == nil,
		StartedAtMs:  startedAt.UnixMilli(),
	}
	if jobErr != nil {
		req.ErrorMessage = jobErr.Error()
	}

	var (
		resp *pb.JobResultResponse
		err  error
	)
	for attempt := 1; attempt <= 3; attempt++ {
		err = w.callScheduler(context.Background(), 3*time.Second, func(rpcCtx context.Context, client pb.SchedulerServiceClient) error {
			var rpcErr error
			resp, rpcErr = client.ReportResult(rpcCtx, req)
			return rpcErr
		})
		if err == nil {
			break
		}
		if attempt < 3 {
			time.Sleep(time.Duration(attempt) * 250 * time.Millisecond)
		}
	}

	if err != nil {
		w.log.Error("failed to report result after retries", zap.String("job_id", jobID), zap.Error(err))
		return
	}

	if resp == nil || !resp.Accepted {
		w.log.Warn("result rejected by scheduler — stale lease",
			zap.String("job_id", jobID),
		)
		return
	}

	w.log.Info("job result accepted",
		zap.String("job_id", jobID),
		zap.Bool("success", jobErr == nil),
	)
}

// ─────────────────────────────────────────
// Main entrypoint
// ─────────────────────────────────────────

func main() {
	log, _ := zap.NewProduction()
	defer log.Sync()

	cfg := config.Default()
	cfg.LoadFromEnv()

	// Worker identity from environment variables
	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		workerID = uuid.New().String()
	}

	tenantID := os.Getenv("TENANT_ID")
	if tenantID == "" {
		tenantID = "default"
	}

	workerAddr := os.Getenv("WORKER_ADDR")
	if workerAddr == "" {
		workerAddr = fmt.Sprintf("localhost:%d", cfg.WorkerPort)
	}

	rawSchedAddrs := os.Getenv("SCHEDULER_ADDRS")
	if rawSchedAddrs == "" {
		rawSchedAddrs = os.Getenv("SCHEDULER_ADDR")
	}
	schedulerAddrs := parseSchedulerAddrs(rawSchedAddrs)
	if len(schedulerAddrs) == 0 {
		schedulerAddrs = []string{fmt.Sprintf("localhost:%d", cfg.SchedulerPort)}
	}

	workerToken := os.Getenv("WORKER_TOKEN")
	if workerToken == "" {
		log.Fatal("WORKER_TOKEN environment variable is required")
	}

	// TLS configuration (optional) — apply before dialing scheduler for registration
	if os.Getenv("TLS_ENABLED") == "true" {
		cfg.TLSEnabled = true
		cfg.TLSCertFile = os.Getenv("TLS_CERT_FILE")
		cfg.TLSKeyFile = os.Getenv("TLS_KEY_FILE")
		if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
			log.Fatal("TLS_CERT_FILE and TLS_KEY_FILE are required when TLS_ENABLED=true")
		}
	}

	worker := NewWorker(workerID, tenantID, workerAddr, schedulerAddrs, workerToken, cfg, log)

	ctx := context.Background()

	// Register with scheduler (with bounded startup retry while containers boot)
	var regErr error
	for attempt := 1; attempt <= 10; attempt++ {
		if regErr = worker.register(ctx); regErr == nil {
			break
		}
		log.Warn("waiting for scheduler to accept registration",
			zap.Int("attempt", attempt),
			zap.Error(regErr),
		)
		time.Sleep(time.Second)
	}
	if regErr != nil {
		log.Fatal("failed to register with scheduler", zap.Error(regErr))
	}

	// Start heartbeat loop
	bgCtx, bgCancel := context.WithCancel(ctx)
	defer bgCancel()
	go worker.startHeartbeat(bgCtx)

	// Start gRPC server so scheduler can dispatch jobs to us
	lis, err := net.Listen("tcp", workerAddr)
	if err != nil {
		log.Fatal("failed to listen", zap.Error(err))
	}

	serverOpts := []grpc.ServerOption{
		grpc.UnaryInterceptor(workerAuthInterceptor(workerToken)),
	}
	if cfg.TLSEnabled {
		creds, err := credentials.NewServerTLSFromFile(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			log.Fatal("failed to load TLS credentials", zap.Error(err))
		}
		serverOpts = append(serverOpts, grpc.Creds(creds))
		log.Info("TLS enabled for worker gRPC server")
	}

	grpcServer := grpc.NewServer(serverOpts...)
	pb.RegisterWorkerServiceServer(grpcServer, worker)

	log.Info("worker starting",
		zap.String("worker_id", workerID),
		zap.String("address", workerAddr),
		zap.Strings("schedulers", schedulerAddrs),
	)

	// Graceful shutdown with drain
	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
		<-quit
		log.Info("shutting down worker — draining active jobs...")

		// Tell scheduler we're draining (no new jobs will be dispatched)
		worker.drain(context.Background())

		// Wait for active jobs to finish (up to 60 seconds)
		drainDeadline := time.After(60 * time.Second)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
	drainLoop:
		for {
			select {
			case <-drainDeadline:
				log.Warn("drain timeout — forcing shutdown with active jobs")
				break drainLoop
			case <-ticker.C:
				worker.mu.Lock()
				remaining := len(worker.activeJobs)
				worker.mu.Unlock()
				if remaining == 0 {
					log.Info("all jobs drained — shutting down cleanly")
					break drainLoop
				}
				log.Info("waiting for jobs to drain", zap.Int("remaining", remaining))
			}
		}

		bgCancel()
		grpcServer.GracefulStop()
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal("gRPC server failed", zap.Error(err))
	}
}