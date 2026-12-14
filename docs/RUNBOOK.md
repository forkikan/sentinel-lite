# Sentinel-Lite Operations & Incident Runbook

Standard operating procedures (SOP) for on-call triage and recovery when `sentinel-lite` fires alerts or opens a circuit breaker.

---

## 1. Circuit Breaker `OPEN` (Restart Storm Guard Triggered)

**Symptom**
- `sentinel_circuit_breaker_open{service_id="<svc>"} == 1`
- `/api/status` shows `"breakers": {"<svc>": "OPEN"}`
- Tier 1 auto-remediation stopped after 3 consecutive failed restart+verify cycles.

**Triage Steps**
1. Inspect the auto-generated RCA report:
   ```bash
   curl -s -X POST http://127.0.0.1:8799/api/rca/generate \
     -H 'Content-Type: application/json' \
     -d '{"service_id":"<svc>"}'
   ```
2. Check recent remediation records in `/api/status` (`remediations`) and service logs on the target host (OOM kill, config syntax error, upstream DB down, port conflict).
3. Fix the underlying root cause manually and verify the target health endpoint returns HTTP `200`.
4. Reset the circuit breaker only after manual verification:
   ```bash
   curl -s -X POST http://127.0.0.1:8799/api/breaker/reset \
     -H 'Content-Type: application/json' \
     -d '{"service_id":"<svc>"}'
   ```

---

## 2. Topology Cascade (`suppressed` Alerts)

**Symptom**
- Multiple services show `"status": "suppressed"` with `"suppressed_by": "<root_service_or_node>"`.
- `sentinel_alerts_suppressed > 0` while `sentinel_alerts_firing == 1`.

**Triage Steps**
1. Do **not** chase downstream suppressed services. Focus exclusively on the single `firing` root cause (`suppressed_by` target).
2. If `suppressed_by` is `node:<node_id>:down`, check host reachability, network switch, power, or `sentinel-agent` process health on that `always_on` node.
3. Once the root node/service recovers and clears hysteresis (`min_ok_streak`), downstream alerts resolve automatically.

---

## 3. Tier 0 Read-Only LogWatch Alert

**Symptom**
- Alert on `log_size_mb > max_size_mb` or `log_tail_errors > 0`.
- Remember: `sentinel-lite` **never** truncates, rotates, or deletes watched log files.

**Triage Steps**
1. Inspect the tail of the reported log file directly on the host.
2. If log size breached threshold, check `logrotate` / cron rotation jobs or disk usage (`df -h`).
3. If `log_tail_errors > 0`, inspect the `detail` snippet in `/api/alerts?active=1` to confirm whether it is a transient upstream error or a persistent crash loop.

---

## 4. Storage Hygiene (SQLite WAL & Retention)

- `sentinel-lite` enforces SQLite WAL mode and auto-prunes raw metrics/remediations older than `raw_retention_days` (default `7` days) hourly.
- To check DB size on edge nodes:
  ```bash
  ls -lh .sentinel_state/
  ```
- Safe online backup (read-only snapshot without stopping `sentinel-lite`):
  ```bash
  sqlite3 .sentinel_state/sentinel.db ".backup '/tmp/sentinel_backup.db'"
  ```
