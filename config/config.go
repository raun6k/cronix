package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	// Server
	SchedulerPort int
	WorkerPort    int

	// Scheduling & HA
	DispatchInterval   time.Duration // fallback polling interval for dispatcher
	LeaderPollInterval time.Duration // leader election poll/verify interval

	// Heartbeat
	HeartbeatInterval time.Duration // how often workers ping
	HeartbeatTimeout  time.Duration // how long before marked dead
	MissedHeartbeats  int           // how many misses before dead

	// Lease
	LeaseDuration time.Duration // how long a job lease lasts
	LeaseRenewAt  time.Duration // renew when this much time left
	GracePeriod   time.Duration // extra time before reaping

	// Retries
	MaxRetries     int
	RetryBaseDelay time.Duration // exponential backoff base
	RetryMaxDelay  time.Duration // cap on backoff

	// Timeouts
	DispatchTimeout time.Duration // time to assign a job
	RunTimeout      time.Duration // max time a job can run

	// Queue & Worker Capacity
	MaxQueueLength  int
	MaxPayloadBytes int
	MaxWorkerCount  int
	WorkerMaxJobs   int // max concurrent jobs per worker

	// Database
	DatabaseURL string

	// Observability
	MetricsPort int
	LogLevel    string // "debug", "info", "warn", "error"

	// Security
	APIToken          string // shared secret for client → scheduler auth
	WorkerTokenSecret string // shared secret for worker → scheduler auth
	TLSEnabled        bool
	TLSCertFile       string
	TLSKeyFile        string

	// Rate limiting
	RateLimitPerSecond int           // max requests per second per tenant
	RateLimitBurst     int           // burst allowance above steady rate
	RateLimitWindow    time.Duration // sliding window for cleanup

	// Tenant
	DefaultTenantQuota int // max jobs per tenant in queue
}

func Default() *Config {
	return &Config{
		// Server
		SchedulerPort: 50051,
		WorkerPort:    50052,

		// Scheduling & HA
		DispatchInterval:   100 * time.Millisecond,
		LeaderPollInterval: 5 * time.Second,

		// Heartbeat
		HeartbeatInterval: 5 * time.Second,
		HeartbeatTimeout:  15 * time.Second,
		MissedHeartbeats:  3,

		// Lease
		LeaseDuration: 30 * time.Second,
		LeaseRenewAt:  10 * time.Second,
		GracePeriod:   5 * time.Second,

		// Retries
		MaxRetries:     5,
		RetryBaseDelay: 2 * time.Second,
		RetryMaxDelay:  60 * time.Second,

		// Timeouts
		DispatchTimeout: 10 * time.Second,
		RunTimeout:      5 * time.Minute,

		// Queue & Worker Capacity
		MaxQueueLength:  10000,
		MaxPayloadBytes: 1048576, // 1MB
		MaxWorkerCount:  100,
		WorkerMaxJobs:   10,

		// Database
		DatabaseURL: "", // must be set via DATABASE_URL env var

		// Observability
		MetricsPort: 9090,
		LogLevel:    "info",

		// Security — no defaults; must be set via env vars
		APIToken:          "",
		WorkerTokenSecret: "",
		TLSEnabled:        false,

		// Rate limiting
		RateLimitPerSecond: 50,
		RateLimitBurst:     100,
		RateLimitWindow:    1 * time.Minute,

		// Tenant
		DefaultTenantQuota: 1000,
	}
}

// LoadFromEnv applies optional environment variable overrides on top of the
// current Config values. Invalid or non-positive values are ignored so
// defaults remain safe.
func (c *Config) LoadFromEnv() {
	if v, ok := envInt("SCHEDULER_PORT"); ok {
		c.SchedulerPort = v
	}
	if v, ok := envInt("WORKER_PORT"); ok {
		c.WorkerPort = v
	}
	if v, ok := envInt("METRICS_PORT"); ok {
		c.MetricsPort = v
	}
	if v, ok := envDuration("DISPATCH_INTERVAL"); ok {
		c.DispatchInterval = v
	}
	if v, ok := envDuration("LEADER_POLL_INTERVAL"); ok {
		c.LeaderPollInterval = v
	}
	if v, ok := envDuration("HEARTBEAT_INTERVAL"); ok {
		c.HeartbeatInterval = v
	}
	if v, ok := envDuration("HEARTBEAT_TIMEOUT"); ok {
		c.HeartbeatTimeout = v
	}
	if v, ok := envDuration("LEASE_DURATION"); ok {
		c.LeaseDuration = v
		// Keep renewal interval proportional if lease duration was shortened
		// and LEASE_RENEW_AT is not explicitly overridden.
		if c.LeaseRenewAt >= c.LeaseDuration {
			renew := c.LeaseDuration / 3
			if renew < time.Second {
				renew = time.Second
			}
			c.LeaseRenewAt = renew
		}
	}
	if v, ok := envDuration("LEASE_RENEW_AT"); ok {
		c.LeaseRenewAt = v
	}
	if v, ok := envInt("RATE_LIMIT_RPS"); ok {
		c.RateLimitPerSecond = v
	}
	if v, ok := envInt("RATE_LIMIT_BURST"); ok {
		c.RateLimitBurst = v
	}
	if v, ok := envInt("DEFAULT_TENANT_QUOTA"); ok {
		c.DefaultTenantQuota = v
	}
	if v, ok := envInt("WORKER_MAX_JOBS"); ok {
		c.WorkerMaxJobs = v
	}
}

func envInt(key string) (int, bool) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

func envDuration(key string) (time.Duration, bool) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, false
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, false
	}
	return d, true
}
