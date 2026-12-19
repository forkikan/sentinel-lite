# Sentinel-Lite Domain Glossary

### Control Plane
The central lightweight HTTP/SQLite service (`sentinel.py server`) that ingests telemetry, evaluates SLO burn rates and topology suppression, manages incidents/circuit breakers, and executes local-only remediation.
_Avoid:_ master, coordinator, server-agent

### Edge Agent
A zero-dependency telemetry collector (`sentinel.py agent`) running on any monitored host that pushes host, probe, and log metrics into the Control Plane through a bounded `RingBuffer`.
_Avoid:_ worker, executor, remote runner

### Local Node
The single host running the Control Plane, identified by optional `local_node_id` in config; it is the only node permitted to run `Remediation Level 1` commands and local `/api/logs/tail` reads.
_Avoid:_ primary node, master node

### Node Role
The expected availability contract of a node: `always_on` (heartbeat timeout triggers alerts and child suppression) or `ephemeral_workstation` (heartbeat timeout goes silent).
_Avoid:_ node type, host class

### Node Status
The live heartbeat state of a node persisted in SQLite: `online` (heartbeat fresh), `down` (`always_on` node exceeded `heartbeat_timeout_sec`), or `sleeping` (`ephemeral_workstation` exceeded timeout, silent).
_Avoid:_ offline, dead, inactive

### Remediation Level
The per-probe or per-log-watch automation authority (`0` read-only inspection, `1` local auto-remediate with circuit breaker and 2/2 verify, `2` advisory-only alert for stateful or remote services); stored as `tier` in JSON config for backward compatibility.
_Avoid:_ observability tier, severity, priority

### Observability Profile
The deployment stack chosen for metrics and log retention: `Built-in` (zero-dep SQLite + inline SVG + 64 KB log tail), `Lightweight` (VictoriaMetrics + VictoriaLogs + Fluent Bit), or `Enterprise` (Prometheus + Grafana + ELK/Loki).
_Avoid:_ tier, remediation tier, monitoring level

### Semantic Hang
A failure mode where a service process PID remains alive (invisible to `procd`/`systemd`/`launchd`), but its HTTP/TCP semantic probe returns 5xx errors or times out.
_Avoid:_ process crash, hang-up, OOM

### Topology Suppression
DAG-based alert silencing across service `depends_on` edges and node `parent_node` links so only the top-most unhealthy root cause stays `firing` while downstream dependents become `suppressed`.
_Avoid:_ alert muting, alert grouping, dedup

### Circuit Breaker
A per-service storm guard (`CLOSED` / `OPEN`) persisted in SQLite that halts `Remediation Level 1` restarts after `max_failures` consecutive failed verify cycles until explicitly reset via `/api/breaker/reset`.
_Avoid:_ rate limiter, cooldown, lock

### Hysteresis Streak
Consecutive failure (`min_fail_streak`) or recovery (`min_ok_streak`) counters advanced strictly on newly arrived probe samples (`ts > last_seen_ts`) to prevent flapping and false streaks when evaluation runs faster than ingestion.
_Avoid:_ retry count, poll count

### Edge-Triggered Alert
A notification or event recorded only on state transitions (e.g., `resolved -> firing`, `CLOSED -> OPEN`, `firing -> resolved`) rather than on every evaluation tick.
_Avoid:_ periodic alert, heartbeat alert
