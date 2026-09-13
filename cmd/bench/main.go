package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "github.com/raun6k/cronix/proto"
)

type readyResp struct {
	Ready      bool   `json:"ready"`
	Leader     bool   `json:"leader"`
	InstanceID string `json:"instance_id"`
}

type benchSummary struct {
	TotalJobs               int     `json:"total_jobs"`
	Succeeded               int     `json:"succeeded"`
	FailedOrDLQ             int     `json:"failed_or_dlq"`
	Concurrency             int     `json:"concurrency"`
	Tenants                 int     `json:"tenants"`
	SubmitThroughputJPS     float64 `json:"submit_throughput_jps"`
	DispatchThroughputJPS   float64 `json:"dispatch_throughput_jps"`
	CompletionThroughputJPS float64 `json:"completion_throughput_jps"`
	DriftP50Ms              float64 `json:"drift_p50_ms"`
	DriftP95Ms              float64 `json:"drift_p95_ms"`
	DriftP99Ms              float64 `json:"drift_p99_ms"`
	DriftMaxMs              float64 `json:"drift_max_ms"`
	E2EP50Ms                float64 `json:"e2e_p50_ms"`
	E2EP95Ms                float64 `json:"e2e_p95_ms"`
	E2EP99Ms                float64 `json:"e2e_p99_ms"`
	TotalWallSeconds        float64 `json:"total_wall_seconds"`
	FailoverElectionSec     float64 `json:"failover_election_seconds,omitempty"`
	FailoverRecoverySec     float64 `json:"failover_recovery_seconds,omitempty"`
	FailoverKilledNode      string  `json:"failover_killed_node,omitempty"`
	FailoverPromotedNode    string  `json:"failover_promoted_node,omitempty"`
}

type failoverPool struct {
	addrs []string
	token string
	conns []*grpc.ClientConn
	clis  []pb.SchedulerServiceClient
	idx   atomic.Uint64
}

func newFailoverPool(addrs []string, token string) (*failoverPool, error) {
	p := &failoverPool{addrs: addrs, token: token}
	for _, addr := range addrs {
		conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			p.close()
			return nil, fmt.Errorf("dial %s: %w", addr, err)
		}
		p.conns = append(p.conns, conn)
		p.clis = append(p.clis, pb.NewSchedulerServiceClient(conn))
	}
	return p, nil
}

func (p *failoverPool) close() {
	for _, c := range p.conns {
		_ = c.Close()
	}
}

func (p *failoverPool) call(ctx context.Context, fn func(context.Context, pb.SchedulerServiceClient) error) error {
	start := int(p.idx.Add(1) % uint64(len(p.clis)))
	var lastErr error
	for i := 0; i < len(p.clis); i++ {
		idx := (start + i) % len(p.clis)
		rpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		rpcCtx = metadata.AppendToOutgoingContext(rpcCtx, "authorization", "Bearer "+p.token)
		err := fn(rpcCtx, p.clis[idx])
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	return lastErr
}

func main() {
	numJobs := flag.Int("jobs", 1000, "Total number of jobs to submit")
	concurrency := flag.Int("concurrency", 50, "Number of concurrent submitter goroutines")
	numTenants := flag.Int("tenants", 10, "Number of distinct tenants to spread load across")
	payloadType := flag.String("payload-type", "sleep", "Payload type: sleep or shell")
	sleepMs := flag.Int("sleep-ms", 50, "Sleep duration in ms when payload-type=sleep")
	addrsFlag := flag.String("addrs", "localhost:50051,localhost:50053", "Comma-separated scheduler gRPC addresses")
	httpAddrsFlag := flag.String("http-addrs", "http://localhost:9090,http://localhost:9092", "Comma-separated scheduler HTTP health addresses")
	runFailover := flag.Bool("failover", false, "Run leader-kill failover recovery benchmark after load test")
	jsonOut := flag.String("json", "", "Optional path to write JSON summary")
	flag.Parse()

	apiToken := os.Getenv("API_TOKEN")
	if apiToken == "" {
		fmt.Fprintln(os.Stderr, "Error: API_TOKEN environment variable is required")
		os.Exit(1)
	}

	addrs := splitCSV(*addrsFlag)
	httpAddrs := splitCSV(*httpAddrsFlag)
	if len(addrs) == 0 {
		fmt.Fprintln(os.Stderr, "Error: --addrs cannot be empty")
		os.Exit(1)
	}

	pool, err := newFailoverPool(addrs, apiToken)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize gRPC pool: %v\n", err)
		os.Exit(1)
	}
	defer pool.close()

	var payload string
	switch *payloadType {
	case "shell":
		payload = `{"type":"shell","command":"echo bench_pass"}`
	default:
		payload = fmt.Sprintf(`{"type":"sleep","duration_ms":%d}`, *sleepMs)
	}

	runTag := uuid.NewString()[:8]
	fmt.Printf("=== Cronix Load Benchmark (run=%s) ===\n", runTag)
	fmt.Printf("Jobs: %d | Concurrency: %d | Tenants: %d | Payload: %s\n\n", *numJobs, *concurrency, *numTenants, payload)

	// 1. Concurrent submission
	jobIDs := make([]string, *numJobs)
	var submitErrors atomic.Int64
	workCh := make(chan int, *numJobs)
	for i := 0; i < *numJobs; i++ {
		workCh <- i
	}
	close(workCh)

	benchStart := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range workCh {
				tenant := fmt.Sprintf("bench-%s-%d", runTag, idx%*numTenants)
				req := &pb.SubmitJobRequest{
					RequestId:    fmt.Sprintf("bench-%s-%d", runTag, idx),
					TenantId:     tenant,
					Priority:     "MEDIUM",
					Payload:      payload,
					MaxRetries:   3,
					RunTimeoutMs: 60000,
				}
				var jobID string
				err := pool.call(context.Background(), func(ctx context.Context, c pb.SchedulerServiceClient) error {
					resp, rpcErr := c.SubmitJob(ctx, req)
					if rpcErr != nil {
						return rpcErr
					}
					jobID = resp.JobId
					return nil
				})
				if err != nil {
					submitErrors.Add(1)
					continue
				}
				jobIDs[idx] = jobID
			}
		}()
	}
	wg.Wait()
	submitElapsed := time.Since(benchStart)

	submitted := 0
	for _, id := range jobIDs {
		if id != "" {
			submitted++
		}
	}
	if submitted == 0 {
		fmt.Fprintf(os.Stderr, "All submissions failed (%d errors)\n", submitErrors.Load())
		os.Exit(1)
	}
	fmt.Printf("Submitted %d/%d jobs in %.2fs (%.1f jobs/s, %d errors)\n",
		submitted, *numJobs, submitElapsed.Seconds(), float64(submitted)/submitElapsed.Seconds(), submitErrors.Load())

	// 2. Poll until all submitted jobs reach a terminal state
	fmt.Println("Waiting for all jobs to complete...")
	results := make(map[string]*pb.Job, submitted)
	pending := make(map[string]struct{}, submitted)
	for _, id := range jobIDs {
		if id != "" {
			pending[id] = struct{}{}
		}
	}

	deadline := time.Now().Add(5 * time.Minute)
	for len(pending) > 0 && time.Now().Before(deadline) {
		ids := make([]string, 0, len(pending))
		for id := range pending {
			ids = append(ids, id)
		}

		var mu sync.Mutex
		pollCh := make(chan string, len(ids))
		for _, id := range ids {
			pollCh <- id
		}
		close(pollCh)

		var pwg sync.WaitGroup
		pollWorkers := 20
		if len(ids) < pollWorkers {
			pollWorkers = len(ids)
		}
		for i := 0; i < pollWorkers; i++ {
			pwg.Add(1)
			go func() {
				defer pwg.Done()
				for id := range pollCh {
					var got *pb.Job
					err := pool.call(context.Background(), func(ctx context.Context, c pb.SchedulerServiceClient) error {
						resp, rpcErr := c.GetJob(ctx, &pb.GetJobRequest{JobId: id})
						if rpcErr != nil {
							return rpcErr
						}
						if resp.Found {
							got = resp.Job
						}
						return nil
					})
					if err != nil || got == nil {
						continue
					}
					if isTerminal(got.Status) {
						mu.Lock()
						results[id] = got
						delete(pending, id)
						mu.Unlock()
					}
				}
			}()
		}
		pwg.Wait()

		if len(pending) > 0 {
			time.Sleep(250 * time.Millisecond)
		}
	}
	totalElapsed := time.Since(benchStart)

	// 3. Aggregate metrics
	var (
		succeeded       int
		failedOrDLQ     int
		driftsMs        []float64
		e2eMs           []float64
		minCreatedMs    int64 = math.MaxInt64
		maxDispatchedMs int64
	)

	for _, j := range results {
		if j.Status == "SUCCEEDED" {
			succeeded++
		} else {
			failedOrDLQ++
		}
		if j.CreatedAtMs > 0 && j.CreatedAtMs < minCreatedMs {
			minCreatedMs = j.CreatedAtMs
		}
		if j.DispatchedAtMs > maxDispatchedMs {
			maxDispatchedMs = j.DispatchedAtMs
		}
		if j.CreatedAtMs > 0 && j.StartedAtMs > 0 {
			drift := float64(j.StartedAtMs - j.CreatedAtMs)
			if drift < 0 {
				drift = 0
			}
			driftsMs = append(driftsMs, drift)
		}
		if j.CreatedAtMs > 0 && j.CompletedAtMs > 0 {
			e2e := float64(j.CompletedAtMs - j.CreatedAtMs)
			if e2e < 0 {
				e2e = 0
			}
			e2eMs = append(e2eMs, e2e)
		}
	}

	sort.Float64s(driftsMs)
	sort.Float64s(e2eMs)

	dispatchWindowSec := totalElapsed.Seconds()
	if minCreatedMs < math.MaxInt64 && maxDispatchedMs > minCreatedMs {
		dispatchWindowSec = float64(maxDispatchedMs-minCreatedMs) / 1000.0
	}

	summary := benchSummary{
		TotalJobs:               submitted,
		Succeeded:               succeeded,
		FailedOrDLQ:             failedOrDLQ + len(pending),
		Concurrency:             *concurrency,
		Tenants:                 *numTenants,
		SubmitThroughputJPS:     float64(submitted) / submitElapsed.Seconds(),
		DispatchThroughputJPS:   float64(len(results)) / dispatchWindowSec,
		CompletionThroughputJPS: float64(succeeded) / totalElapsed.Seconds(),
		DriftP50Ms:              percentile(driftsMs, 50),
		DriftP95Ms:              percentile(driftsMs, 95),
		DriftP99Ms:              percentile(driftsMs, 99),
		DriftMaxMs:              percentile(driftsMs, 100),
		E2EP50Ms:                percentile(e2eMs, 50),
		E2EP95Ms:                percentile(e2eMs, 95),
		E2EP99Ms:                percentile(e2eMs, 99),
		TotalWallSeconds:        totalElapsed.Seconds(),
	}

	// 4. Optional failover recovery benchmark
	if *runFailover && len(httpAddrs) >= 2 {
		fmt.Println("\n=== Leader Failover Recovery Benchmark ===")
		elecSec, recSec, killed, promoted, fErr := measureFailover(pool, httpAddrs, runTag)
		if fErr != nil {
			fmt.Fprintf(os.Stderr, "Failover benchmark warning: %v\n", fErr)
		} else {
			summary.FailoverElectionSec = elecSec
			summary.FailoverRecoverySec = recSec
			summary.FailoverKilledNode = killed
			summary.FailoverPromotedNode = promoted
		}
	}

	printSummary(summary)

	if *jsonOut != "" {
		data, _ := json.MarshalIndent(summary, "", "  ")
		if err := os.WriteFile(*jsonOut, data, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to write JSON output: %v\n", err)
			os.Exit(1)
		}
	}
}

func measureFailover(pool *failoverPool, httpAddrs []string, runTag string) (float64, float64, string, string, error) {
	httpClient := &http.Client{Timeout: 2 * time.Second}

	var leaderNode, standbyURL, standbyNode string
	for _, base := range httpAddrs {
		r, err := fetchReady(httpClient, base)
		if err != nil || !r.Ready {
			continue
		}
		if r.Leader {
			leaderNode = r.InstanceID
		} else {
			standbyURL = base
			standbyNode = r.InstanceID
		}
	}
	if leaderNode == "" || standbyURL == "" {
		return 0, 0, "", "", fmt.Errorf("could not identify both leader (%q) and standby (%q)", leaderNode, standbyURL)
	}

	fmt.Printf("Active leader: %s | Standby: %s (%s)\n", leaderNode, standbyNode, standbyURL)
	fmt.Printf("Killing leader %s...\n", leaderNode)

	t0 := time.Now()
	if out, err := exec.Command("docker", "compose", "kill", leaderNode).CombinedOutput(); err != nil {
		return 0, 0, "", "", fmt.Errorf("docker compose kill %s failed: %v (%s)", leaderNode, err, string(out))
	}

	// Poll standby /ready every 50ms until promoted
	var electionDur time.Duration
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		r, err := fetchReady(httpClient, standbyURL)
		if err == nil && r.Ready && r.Leader {
			electionDur = time.Since(t0)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if electionDur == 0 {
		_ = exec.Command("docker", "compose", "start", leaderNode).Run()
		return 0, 0, "", "", fmt.Errorf("standby %s did not promote within 20s", standbyNode)
	}

	// Submit a probe job through surviving scheduler and wait until SUCCEEDED
	var probeID string
	err := pool.call(context.Background(), func(ctx context.Context, c pb.SchedulerServiceClient) error {
		resp, rpcErr := c.SubmitJob(ctx, &pb.SubmitJobRequest{
			RequestId:    "failover-probe-" + runTag,
			TenantId:     "bench-failover",
			Priority:     "HIGH",
			Payload:      `{"type":"shell","command":"echo failover_pass"}`,
			MaxRetries:   3,
			RunTimeoutMs: 30000,
		})
		if rpcErr != nil {
			return rpcErr
		}
		probeID = resp.JobId
		return nil
	})
	if err != nil {
		_ = exec.Command("docker", "compose", "start", leaderNode).Run()
		return electionDur.Seconds(), 0, leaderNode, standbyNode, fmt.Errorf("probe submit failed: %w", err)
	}

	var recoveryDur time.Duration
	probeDeadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(probeDeadline) {
		var st string
		_ = pool.call(context.Background(), func(ctx context.Context, c pb.SchedulerServiceClient) error {
			resp, rpcErr := c.GetJob(ctx, &pb.GetJobRequest{JobId: probeID})
			if rpcErr == nil && resp.Found {
				st = resp.Job.Status
			}
			return rpcErr
		})
		if st == "SUCCEEDED" {
			recoveryDur = time.Since(t0)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Bring killed scheduler back up as standby
	_ = exec.Command("docker", "compose", "start", leaderNode).Run()

	fmt.Printf("Standby %s promoted in %.2fs | First job dispatched & completed in %.2fs\n",
		standbyNode, electionDur.Seconds(), recoveryDur.Seconds())

	return electionDur.Seconds(), recoveryDur.Seconds(), leaderNode, standbyNode, nil
}

func fetchReady(client *http.Client, baseURL string) (*readyResp, error) {
	resp, err := client.Get(strings.TrimRight(baseURL, "/") + "/ready")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var r readyResp
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

func printSummary(s benchSummary) {
	fmt.Println("\n=== Benchmark Summary (Markdown) ===")
	fmt.Println("| Metric | Result |")
	fmt.Println("| :--- | :--- |")
	fmt.Printf("| **Jobs Completed** | %d / %d (%.1f%%) in %.2fs |\n",
		s.Succeeded, s.TotalJobs, float64(s.Succeeded)*100.0/float64(s.TotalJobs), s.TotalWallSeconds)
	fmt.Printf("| **Submission Throughput** | %.1f jobs/sec |\n", s.SubmitThroughputJPS)
	fmt.Printf("| **Dispatch Throughput** | %.1f jobs/sec |\n", s.DispatchThroughputJPS)
	fmt.Printf("| **Completion Throughput** | %.1f jobs/sec |\n", s.CompletionThroughputJPS)
	fmt.Printf("| **Scheduling Drift (p50 / p95 / p99)** | %.1f ms / %.1f ms / %.1f ms (max %.1f ms) |\n",
		s.DriftP50Ms, s.DriftP95Ms, s.DriftP99Ms, s.DriftMaxMs)
	fmt.Printf("| **End-to-End Latency (p50 / p95 / p99)** | %.1f ms / %.1f ms / %.1f ms |\n",
		s.E2EP50Ms, s.E2EP95Ms, s.E2EP99Ms)
	if s.FailoverElectionSec > 0 {
		fmt.Printf("| **Leader Failover Recovery** | %.2fs election / %.2fs first-job recovery (%s -> %s) |\n",
			s.FailoverElectionSec, s.FailoverRecoverySec, s.FailoverKilledNode, s.FailoverPromotedNode)
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func isTerminal(st string) bool {
	return st == "SUCCEEDED" || st == "DEAD_LETTER" || st == "CANCELLED"
}

func splitCSV(raw string) []string {
	var out []string
	for _, s := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}
