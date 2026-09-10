package config

import (
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := Default()
	if cfg.DispatchInterval != 100*time.Millisecond {
		t.Fatalf("expected DispatchInterval 100ms, got %v", cfg.DispatchInterval)
	}
	if cfg.LeaderPollInterval != 5*time.Second {
		t.Fatalf("expected LeaderPollInterval 5s, got %v", cfg.LeaderPollInterval)
	}
	if cfg.WorkerMaxJobs != 10 {
		t.Fatalf("expected WorkerMaxJobs 10, got %d", cfg.WorkerMaxJobs)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("DISPATCH_INTERVAL", "50ms")
	t.Setenv("LEADER_POLL_INTERVAL", "1s")
	t.Setenv("LEASE_DURATION", "9s")
	t.Setenv("HEARTBEAT_INTERVAL", "2s")
	t.Setenv("HEARTBEAT_TIMEOUT", "6s")
	t.Setenv("RATE_LIMIT_RPS", "200")
	t.Setenv("RATE_LIMIT_BURST", "400")
	t.Setenv("DEFAULT_TENANT_QUOTA", "5000")
	t.Setenv("WORKER_MAX_JOBS", "50")
	t.Setenv("SCHEDULER_PORT", "50099")

	cfg := Default()
	cfg.LoadFromEnv()

	if cfg.DispatchInterval != 50*time.Millisecond {
		t.Errorf("expected DispatchInterval 50ms, got %v", cfg.DispatchInterval)
	}
	if cfg.LeaderPollInterval != 1*time.Second {
		t.Errorf("expected LeaderPollInterval 1s, got %v", cfg.LeaderPollInterval)
	}
	if cfg.LeaseDuration != 9*time.Second {
		t.Errorf("expected LeaseDuration 9s, got %v", cfg.LeaseDuration)
	}
	// LeaseRenewAt should auto-scale down proportionally when LEASE_DURATION <= default LeaseRenewAt (10s)
	if cfg.LeaseRenewAt != 3*time.Second {
		t.Errorf("expected proportional LeaseRenewAt 3s, got %v", cfg.LeaseRenewAt)
	}
	if cfg.HeartbeatInterval != 2*time.Second {
		t.Errorf("expected HeartbeatInterval 2s, got %v", cfg.HeartbeatInterval)
	}
	if cfg.HeartbeatTimeout != 6*time.Second {
		t.Errorf("expected HeartbeatTimeout 6s, got %v", cfg.HeartbeatTimeout)
	}
	if cfg.RateLimitPerSecond != 200 || cfg.RateLimitBurst != 400 {
		t.Errorf("unexpected rate limits: %d / %d", cfg.RateLimitPerSecond, cfg.RateLimitBurst)
	}
	if cfg.DefaultTenantQuota != 5000 {
		t.Errorf("expected DefaultTenantQuota 5000, got %d", cfg.DefaultTenantQuota)
	}
	if cfg.WorkerMaxJobs != 50 {
		t.Errorf("expected WorkerMaxJobs 50, got %d", cfg.WorkerMaxJobs)
	}
	if cfg.SchedulerPort != 50099 {
		t.Errorf("expected SchedulerPort 50099, got %d", cfg.SchedulerPort)
	}
}

func TestLoadFromEnvIgnoresInvalid(t *testing.T) {
	t.Setenv("DISPATCH_INTERVAL", "not-a-duration")
	t.Setenv("LEADER_POLL_INTERVAL", "-5s")
	t.Setenv("WORKER_MAX_JOBS", "0")

	cfg := Default()
	cfg.LoadFromEnv()

	if cfg.DispatchInterval != 100*time.Millisecond {
		t.Errorf("invalid DISPATCH_INTERVAL should keep default, got %v", cfg.DispatchInterval)
	}
	if cfg.LeaderPollInterval != 5*time.Second {
		t.Errorf("negative LEADER_POLL_INTERVAL should keep default, got %v", cfg.LeaderPollInterval)
	}
	if cfg.WorkerMaxJobs != 10 {
		t.Errorf("non-positive WORKER_MAX_JOBS should keep default, got %d", cfg.WorkerMaxJobs)
	}
}
