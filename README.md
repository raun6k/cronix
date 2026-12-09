<p align="center">
  <img src="assets/hero.svg" alt="Cronix — Fault-tolerant, multi-tenant distributed job scheduler in Go" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/raun6k/cronix/actions/workflows/ci.yml"><img src="https://github.com/raun6k/cronix/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <img src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white" alt="Go 1.26" />
  <img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 16" />
  <img src="https://img.shields.io/badge/gRPC-Protobuf-244C5A" alt="gRPC Protobuf" />
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> •
  <a href="#architecture">Architecture</a> •
  <a href="#benchmarks--chaos-proof">Benchmarks &amp; Chaos</a> •
  <a href="#key-capabilities">Capabilities</a> •
  <a href="#documentation">Docs</a>
</p>

---

**Cronix** is a fault-tolerant, multi-tenant distributed job scheduler written in Go. It accepts jobs over gRPC, persists state in PostgreSQL 16, and dispatches work to a pool of workers with advisory-lock leader election, monotonic `lease_version` fencing, exponential retry backoff, dead-letter forensics with replay, and defense-in-depth security controls.

---

## Quick Start

Requires Docker & Docker Compose and Go 1.26+. No manual `.env` editing needed.

```bash
make up     # Auto-generates .env, builds & starts HA stack (2 schedulers, 3 workers, PG16, Prom/Grafana)
make demo   # Runs mixed jobs, inspects dead-letter autopsy, replays DLQ job, and shows live logs
make chaos  # Kills active leader + mid-flight worker + pauses zombie worker; asserts 0 duplicates & 100% completion
```

Run `make help` for all targets (`make bench`, `make test`, `make test-integration`, `make lint`, `make down`, `make clean`).

---

## Architecture

<p align="center">
  <img src="assets/architecture.svg" alt="Cronix HA System Architecture" width="100%" />
</p>

- **Advisory-Lock HA:** PostgreSQL session-scoped advisory locks elect a single active coordinator while all scheduler nodes serve stateless gRPC RPCs. Clients and workers fail over automatically across `SCHEDULER_ADDRS`.
- **Lease-Version Fencing:** Every `RenewLease` and `ReportResult` uses a monotonic `lease_version` CAS in PostgreSQL so partitioned or paused zombie workers can never commit stale results.
- **Zero-Broker Durability:** Job state, leases, transitions, cron schedules, tenant quotas, and secret-scrubbed DLQ autopsy reports live in PostgreSQL 16 using `FOR UPDATE SKIP LOCKED`.

---

## Benchmarks & Chaos Proof

Reproducible on any local Docker host via `make bench` and `make chaos` (measured on Apple Silicon macOS / Docker Desktop: 2 schedulers, 3 workers, PostgreSQL 16).

<p align="center">
  <img src="assets/proof-benchmarks.svg" alt="Cronix Load Benchmark and Chaos Test Proof" width="100%" />
</p>

<details>
<summary><strong>Full Benchmark &amp; Chaos Tables</strong> (click to expand)</summary>

### Load & Failover Benchmark (`make bench JOBS=1000 CONCURRENCY=50`)

1,000 concurrent jobs (`{"type":"sleep","duration_ms":50}`) submitted across 10 tenants into 150 worker execution slots (3 workers × 50 `WORKER_MAX_JOBS`), followed by a live `docker compose kill` on the active leader (`LEADER_POLL_INTERVAL=1s`):

| Metric | Result |
| :--- | :--- |
| **Jobs Completed** | **1,000 / 1,000 (100.0%)** in `2.75s` (0 errors) |
| **Submission Throughput** | **3,573.8 jobs/sec** |
| **Dispatch Throughput** | **388.2 jobs/sec** |
| **Completion Throughput** | **363.3 jobs/sec** |
| **Scheduling Drift (p50 / p95 / p99)** | **1,311 ms / 2,276 ms / 2,338 ms** *(queue drain across 150 slots)* |
| **End-to-End Latency (p50 / p95 / p99)** | **1,376 ms / 2,335 ms / 2,391 ms** |
| **Leader Failover Recovery** | **0.37s** election / **0.42s** first-job recovery (`scheduler → scheduler-standby`) |

### Automated Chaos & Fault-Injection (`make chaos`)

Submits 60 jobs (40 × 4s sleep + 20 shell) and injects three live faults mid-flight: **(1)** `docker kill` on active leader, **(2)** `docker kill` on `worker-1` with 10 in-flight jobs, **(3)** `docker pause` on `worker-2` past lease expiry (`8s`) followed by unpause to verify zombie fencing:

| Assertion | Expected | Actual | Status |
| :--- | :--- | :--- | :--- |
| **Eventual Completion** | 60 / 60 (100%) | **60 / 60 (100%)** | PASS |
| **Stuck / Failed / DLQ Jobs** | 0 | **0** | PASS |
| **Duplicate Completions** (`job_transitions`) | 0 | **0** | PASS |
| **Reclaimed Jobs** (`lease_version >= 2`) | ≥ 1 | **20** | PASS |
| **Leader Failover Time** | < 10.00s | **0.65s** | PASS |

</details>

---

## Key Capabilities

| Area | Details |
| :--- | :--- |
| **High Availability** | PostgreSQL advisory-lock leader election, stateless gRPC RPCs on all nodes, and automatic client/worker failover across `SCHEDULER_ADDRS`. |
| **Lease-Version Fencing** | Monotonic `lease_version` CAS on `RenewLease` and `ReportResult` rejects late results from crashed or partitioned zombie workers. |
| **Dead-Letter Forensics & Replay** | Exhausted jobs produce secret-scrubbed JSONB autopsy reports (reconstructed timeline + probable cause) and replay cleanly via `ReplayJob` (`./bin/client replay --job-id <id>` or `--all`). |
| **Recurring Cron Schedules** | Standard 5-field cron evaluation with deterministic idempotency keys (`schedule:<id>:<unix_ts>`) and configurable missed-run policies (`SKIP`, `RUN_ONCE`, `RUN_ALL`). |
| **Security Hardening** | Dual constant-time Bearer tokens (`API_TOKEN` vs `WORKER_TOKEN`), body-derived per-tenant token-bucket rate limiting, strict binary allowlist (no shell interpreter), dial-time SSRF IP validation, optional gRPC TLS, and secret scrubbing. |
| **Observability** | Prometheus `/metrics` (`scheduler_scheduling_drift_seconds`, `scheduler_job_duration_seconds`, `scheduler_jobs_replayed_total`), `/health` + `/ready` probes, and a pre-provisioned Grafana dashboard. |

---

## Documentation

| Document | Contents |
| :--- | :--- |
| [docs/architecture.md](docs/architecture.md) | System topology, job lifecycle state machine, and **ADRs**: Leader Election vs. `SKIP LOCKED`, Delivery Semantics & Partition Idempotency, and Split-Brain Handling. |
| [docs/api.md](docs/api.md) | gRPC service reference (`SchedulerService`, `WorkerService`, `ReplayJob`), job payload schemas, and CLI commands. |
| [docs/setup.md](docs/setup.md) | Environment variable reference, native execution, local TLS setup, Prometheus metrics, and testing guide. |
| [docs/decisions.md](docs/decisions.md) | Append-only log of technical and security design decisions. |

---

## Testing & CI

```bash
make test              # Unit tests with -race (auth, rate limiting, backoff, allowlist/SSRF, secret scrubber, worker failover)
make test-integration  # Testcontainers PostgreSQL 16 integration tests (concurrent claiming, lease fencing, DLQ replay, leader failover)
make chaos             # Live Docker Compose fault-injection & SQL assertion suite
```

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs `golangci-lint`, `-race` unit tests, PostgreSQL 16 Testcontainers integration tests, and Docker image builds on every push and pull request.
