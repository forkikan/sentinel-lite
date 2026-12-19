# sentinel-lite

**English** | [简体中文](README.zh-CN.md)

> Lean, zero-dependency SRE observability, cross-node SLO topology suppression, and guardrailed Tier 0/1/2 remediation for memory-constrained edge nodes (e.g., 987 MB RAM OpenWrt NAS on Python 3.10.7 + macOS workstations on Python 3.9.6).

## Architecture

`sentinel-lite` is intentionally scoped to **5 lean core modules** (`sentinel_core/`) plus a unified CLI (`sentinel.py`) using only the Python standard library.

```mermaid
flowchart LR
    A["Edge Agent (Zero-dep, RingBuffer)"] -->|"POST /api/ingest"| CP["Control Plane (JSON API + /metrics)"]
    CP --> DB["SQLite WAL (7d TTL)"]
    CP --> SLO["SLO Engine (Burn-Rate + Topology DAG)"]
    SLO -->|"Firing Root Cause"| REM["Tier 0/1/2 Remediator (Circuit Breaker + 2/2 Verify)"]
    SLO -->|"Downstream Suppressed"| AL["Alert & Incident Store"]
    REM -->|"Resolved / Escalated"| RCA["Dual-Mode RCA (Timeline + Optional LLM)"]
```

### Core Layout
- `sentinel_core/model.py` — Config schema, bounded OOM-safe `RingBuffer`, SQLite WAL storage with 7-day TTL pruning.
- `sentinel_core/engine.py` — Multi-window SLO burn-rate + hysteresis, `always_on` vs `ephemeral_workstation` liveness, DAG root-cause suppression, Tier 0/1/2 remediator with circuit breaker, deterministic + optional LLM RCA.
- `sentinel_core/runtime.py` — Host/HTTP/TCP/log-tail collectors, `SentinelAgent`, headless JSON API + Prometheus `/metrics` `ControlPlane`.
- `sentinel_core/chaos.py` — 4 automated end-to-end chaos benchmarks with real MTTR, noise-reduction, and RSS measurement.
- `sentinel.py` — Unified CLI (`server` / `agent` / `demo` / `chaos` / `rca`).

## Edge Design Trade-offs

We explicitly avoid reinventing OS-native or heavyweight tools so total runtime RSS stays under **40 MB** (measured **24.98 MB** on ARM64 OpenWrt NAS and **27.09 MB** on macOS):

| Concern | What We Deliberately Cut | What `sentinel-lite` Focuses On |
|---|---|---|
| **Time-Series DB** | No custom `metrics_1m` rollup engine or TSDB | Lean SQLite WAL + 7-day TTL pruning + `/metrics` for external Prometheus |
| **Log Pipeline** | No full-log DB ingestion, FTS engine, or inode/offset tailer | Read-only `LogWatch` size/error alerting + whitelisted bounded `/api/logs/tail` (last 64 KB) + dark-theme Log Viewer; rotation stays with host `logrotate` |
| **Process Liveness** | No PID/`pgrep` daemon supervision | Leave process keepalive to `launchd`/`procd`/`systemd`; catch **HTTP 500 / timeout semantic hangs** where the PID is alive |
| **Web UI** | No React/Node frontend build chain or custom charting engine | Optional zero-dep single-file status page (`GET /`) with inline SVG trends over SQLite-downsampled series + pre-provisioned Prometheus/Grafana stack |
| **Workstation Noise** | No false paging when laptops sleep | `ephemeral_workstation` role goes silent (`ephemeral_offline`) on heartbeat timeout; `always_on` nodes alert & suppress children |

## Three-Tier Observability Ladder

Pick the lightest tier that meets your retention and visualization needs; all three share the same standard `/metrics` endpoint for Metrics and ship logs through the matching pipeline (built-in read-only tail at Tier 1, VictoriaLogs + Fluent Bit at Tier 2, and ELK/Loki at Tier 3).

| Tier | Metrics + Logs Stack | Runtime Footprint (RSS) | Best For |
|---|---|---|---|
| **1. Built-in (Zero-Dep)** | **Metrics:** `sentinel-lite` SQLite bucket downsampling + single-file inline SVG dashboard (`GET /`, 1h/6h/24h); **Logs:** read-only whitelisted Log Tail API (`/api/logs/tail`, last 64 KB) + in-page Log Viewer | ~25 MB measured (24.98 MB on ARM64 OpenWrt NAS) | 1 GB-class edge nodes, air-gapped LANs, instant incident triage without full-log DB ingestion |
| **2. Lightweight (`deploy/docker-compose.vm.yml`)** | **Metrics:** VictoriaMetrics single-node + `vmui` (15s scrape, 7d retention, 30% memory cap); **Logs:** VictoriaLogs (`v1.15.0`, 7d retention, 30% memory cap) + Fluent Bit edge tailing (`fluent-bit.conf`, SQLite inode/offset DB, 10MB backpressure) | ~100 MB combined | Single-node NAS/homelab needing MetricsQL + centralized log queries with minimal ops |
| **3. Enterprise (root `docker-compose.yml`, unchanged)** | **Metrics:** Prometheus + Grafana (pre-provisioned dashboard); **Logs:** ELK or Loki stack for long-term full-text log search | Hundreds of MB+ | Multi-node production, long-term storage, existing Grafana/Alertmanager/ELK workflows |

```bash
# Tier 2 lightweight VictoriaMetrics + VictoriaLogs + Fluent Bit quickstart
docker compose -f deploy/docker-compose.vm.yml up -d
# Sentinel UI:   http://127.0.0.1:8799/
# vmui:          http://127.0.0.1:8428/vmui
# VictoriaLogs:  http://127.0.0.1:9428/
```

## Quick Start

Requires **Python 3.9.6+** or **Python 3.10.7+** with **zero third-party packages**.

```bash
# 1. One-command local demo (starts mock_target + Control Plane + Agent, injects HTTP 500, self-heals)
python3 sentinel.py demo --port 8799 --duration 3

# 2. Run automated 4-scenario chaos benchmark suite
python3 sentinel.py chaos --json

# 3. Start headless Control Plane (JSON API + Prometheus /metrics)
python3 sentinel.py server --config config.example.json

# 4. Start an edge Agent for a configured node
python3 sentinel.py agent --config config.example.json --node-id edge-node-01

# 5. Generate Markdown RCA report for a service
python3 sentinel.py rca --config config.example.json --service api-gateway --no-llm
```

## Headless JSON API & Prometheus `/metrics`

| Method & Path | Description |
|---|---|
| `GET /` | Zero-dependency single-file live SRE status page with 1h/6h/24h inline SVG trend charts and a read-only Logs Tail viewer (polls `/api/status`, `/api/metrics/series`, `/api/logs/tail`) |
| `GET /health` | Control Plane liveness JSON |
| `GET /api/status` | Nodes, latest SLO evaluations, circuit breaker states, recent remediations |
| `GET /api/alerts?active=1` | Active firing alerts (or all alerts without `active=1`) |
| `GET /api/incidents` | Open/resolved incidents with measured MTTR and RCA Markdown |
| `GET /api/metrics/series?window=1h\|6h\|24h` | SQLite-downsampled trend series for host memory/load, probe latency, and service availability (invalid window falls back to `1h`) |
| `GET /api/logs/tail?watch_id=<id>&q=<text>&level=<ALL\|ERROR\|WARN\|INFO>&limit=<1..500>` | Read-only whitelisted log tail (last 64 KB, never returns filesystem paths; unknown `watch_id` returns `404 {"error":"unknown watch_id"}`; returns latest log metric fallback when file is missing locally) |
| `GET /metrics` | Prometheus text exposition format (`0.0.4`) |
| `POST /api/ingest` | Agent telemetry ingestion endpoint |
| `POST /api/rca/generate` | On-demand RCA Markdown generation (`{"service_id": "..."}`) |
| `POST /api/breaker/reset` | Manually reset an `OPEN` circuit breaker (`{"service_id": "..."}`) |

Sample `/metrics` output:
```text
# HELP sentinel_probe_up Service semantic probe availability (1=up, 0=down)
# TYPE sentinel_probe_up gauge
sentinel_probe_up{node_id="edge-nas",service_id="payment-api"} 1.0
# HELP sentinel_alerts_firing Currently firing alerts
# TYPE sentinel_alerts_firing gauge
sentinel_alerts_firing 0
# HELP sentinel_alerts_suppressed Alerts suppressed by topology dependency
# TYPE sentinel_alerts_suppressed gauge
sentinel_alerts_suppressed 0
# HELP sentinel_circuit_breaker_open Circuit breaker state (1=OPEN, 0=CLOSED)
# TYPE sentinel_circuit_breaker_open gauge
sentinel_circuit_breaker_open{service_id="payment-api"} 0
```

## Dual-Mode RCA

1. **Deterministic Mode (Default, Offline)**: Assembles incident window, measured MTTR, suppressed downstream blast radius, probe availability/latency, host memory, recent error log tail, remediation timeline, and recent `git log` commits.
2. **Optional LLM Mode**: Configure `llm_api_base` + `llm_model` and export `SENTINEL_LLM_API_KEY` (OpenAI-compatible `/chat/completions`) to append a concise Root Cause Hypothesis & Prevention section. Falls back gracefully to deterministic output on any error.

## Cloud-Native & Edge Deployment

### 1. Docker Compose (Control Plane + Agent + Prometheus + Grafana)
```bash
docker compose up --build
# Status UI:  http://127.0.0.1:8799/
# Prometheus: http://127.0.0.1:9090/
# Grafana:    http://127.0.0.1:3000/ (anonymous viewer enabled, Sentinel-Lite dashboard pre-provisioned)
```

### 2. Edge Node Daemons (OpenWrt `procd` / Linux `systemd`)
- **OpenWrt NAS**: See [`deploy/openwrt/sentinel-lite.init`](deploy/openwrt/sentinel-lite.init) (`procd` respawn + boot autostart).
- **Linux (`systemd`)**: See [`deploy/systemd/sentinel-lite.service`](deploy/systemd/sentinel-lite.service) (`MemoryMax=80M`).
- **Webhooks**: `webhook_url` automatically formats payloads for **Feishu / Lark** (`open.feishu.cn` / `open.larksuite.com`) and generic Slack-style `{"text": ...}` webhooks.
- **On-Call Runbook**: See [`docs/RUNBOOK.md`](docs/RUNBOOK.md) for circuit-breaker reset, cascade triage, LogWatch, and SQLite backup SOPs.
- **Architecture & Design FAQ**: See [`docs/ARCHITECTURE_FAQ.md`](docs/ARCHITECTURE_FAQ.md) (中文) for edge trade-offs, topology suppression, guardrailed remediation, and resilience validation deep-dives.
- **Domain Glossary & ADRs**: See [`GLOSSARY.md`](GLOSSARY.md) and [`docs/adr/`](docs/adr/) for canonical domain terms (`Remediation Level` vs `Observability Profile`, `Node Status`) and architectural decision records.

## Verified Chaos Benchmark Results

Verified across both **macOS workstation** (Python 3.9.6 & 3.10.19) and **real ARM64 OpenWrt NAS** (RK3328 aarch64, musl 1.2.5, Python 3.10.7, 987 MB RAM) using `python3 -m unittest discover -s tests -t . -v` (**24/24 passed** including SQLite WAL concurrency, disconnect/reconnect, malformed HTTP, SQLite series downsampling, SVG dashboard, read-only log tail filtering/whitelist/bounded-read/UI, and Feishu webhook resilience tests; CI runs Python 3.9 / 3.10 / 3.12 matrix) and `python3 sentinel.py chaos --json`:

| Benchmark Scenario | macOS Measured Result | ARM64 OpenWrt NAS (987 MB RAM) Measured Result | Status |
|---|---|---|---|
| **Control Plane RSS Footprint** | **27.09 MB** (`< 40 MB` budget) | **24.98 MB** (`< 40 MB` budget, ~2.5% of 987 MB RAM) | PASS |
| **1. HTTP 500 Semantic Hang -> Tier 1 Self-Heal** | Wall MTTR **1.409s** (Incident MTTR **0.78s**), 2/2 probe verified, RCA generated | Wall MTTR **2.887s** (Incident MTTR **2.16s**), 2/2 probe verified, RCA generated | PASS |
| **2. Cross-Node Upstream Failure Cascade (5 services)** | **1** root-cause firing, **4** downstream suppressed (**80.0% noise reduction**), `ephemeral_workstation` silent | **1** root-cause firing, **4** downstream suppressed (**80.0% noise reduction**), `ephemeral_workstation` silent | PASS |
| **3. Log Size Bloat (0.568 MB > 0.5 MB) + Tail `ERROR`** | Tier 0 read-only alert fired; original log file **untouched** | Tier 0 read-only alert fired; original log file **untouched** | PASS |
| **4. Consecutive Remediation Failures -> Storm Guard** | Circuit breaker tripped **OPEN** at **3** attempts; blocked **3** subsequent retry cycles | Circuit breaker tripped **OPEN** at **3** attempts; blocked **3** subsequent retry cycles | PASS |

## Security & Read-Only Boundary

- `configs/local_example.json` is a sanitized template showing **Tier 2 read-only advisory monitoring** (e.g., `wjyun-bridge` and `paper-pool-web`).
- Copy to `configs/local.json` (gitignored) before filling real LAN IPs or paths. Never commit secrets, real LAN addresses, or write to external application databases.
- `/api/logs/tail` only serves `watch_id` entries whitelisted in `config.log_watches`, reads at most the last 64 KB in binary mode, clamps `limit` to `1..500`, and never returns configured filesystem paths.

## License

[MIT](LICENSE)
