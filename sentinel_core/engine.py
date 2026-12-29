"""SLO burn-rate & topology suppression, guardrailed Tier 0/1/2 remediation, and dual-mode RCA."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
from typing import Callable, Dict, List, Optional, Tuple
import urllib.request

from sentinel_core.model import ProbeConfig, SentinelConfig, Storage


@dataclass
class EvaluationResult:
    service_id: str
    node_id: str
    status: str  # "healthy" | "firing" | "suppressed" | "ephemeral_offline"
    severity: str  # "ok" | "warning" | "critical"
    burn_rate_5m: float
    burn_rate_60m: float
    suppressed_by: Optional[str] = None
    reason: str = ""


class SLOEngine:
    """Multi-window SLO burn-rate engine with node-role awareness and dependency root-cause suppression."""

    def __init__(self, config: SentinelConfig, storage: Storage, min_fail_streak: int = 2, min_ok_streak: int = 2) -> None:
        self.config, self.storage = config, storage
        self.min_fail_streak, self.min_ok_streak = min_fail_streak, min_ok_streak
        self._fail_streaks: Dict[str, int] = {}
        self._ok_streaks: Dict[str, int] = {}
        self._active_firing: Dict[str, bool] = {}
        self._last_probe_ts: Dict[str, float] = {}

    def evaluate_all(self, now_ts: Optional[float] = None) -> List[EvaluationResult]:
        now = now_ts if now_ts is not None else time.time()
        nodes_db = {n["node_id"]: n for n in self.storage.list_nodes()}
        down_always_on: Dict[str, bool] = {}
        ephemeral_offline: Dict[str, bool] = {}

        for nid, ncfg in self.config.nodes.items():
            nd = nodes_db.get(nid)
            last_seen = float(nd["last_seen"]) if nd else 0.0
            if nd and (now - last_seen) > ncfg.heartbeat_timeout_sec:
                if ncfg.role == "ephemeral_workstation":
                    ephemeral_offline[nid] = True
                    self.storage.upsert_node(nid, ncfg.role, last_seen, status="sleeping")
                else:
                    down_always_on[nid] = True
                    self.storage.upsert_node(nid, ncfg.role, last_seen, status="down")

        suppressed_nodes: Dict[str, str] = {}
        for nid in self.config.nodes:
            anc = self._find_down_ancestor_node(nid, down_always_on)
            if anc:
                suppressed_nodes[nid] = anc

        for nid, ncfg in self.config.nodes.items():
            nd = nodes_db.get(nid)
            if not nd:
                continue
            if nid in down_always_on:
                anc = suppressed_nodes.get(nid)
                self.storage.upsert_alert({
                    "alert_id": f"node:{nid}:down", "ts": now, "node_id": nid, "service_id": "host",
                    "severity": "critical", "rule": "node_heartbeat_timeout",
                    "message": (f"Suppressed by parent node {anc}" if anc else f"Always-on node {nid} missed heartbeat >{ncfg.heartbeat_timeout_sec}s"),
                    "suppressed_by": f"node:{anc}:down" if anc else None,
                    "status": "suppressed" if anc else "firing",
                })
            elif nid not in ephemeral_offline:
                self.storage.upsert_alert({
                    "alert_id": f"node:{nid}:down", "ts": now, "node_id": nid, "service_id": "host",
                    "severity": "ok", "rule": "node_heartbeat_timeout", "message": f"Node {nid} online",
                    "suppressed_by": None, "status": "resolved", "resolved_ts": now,
                })

        raw = {p.service_id: self._evaluate_probe(p, now, down_always_on, ephemeral_offline, suppressed_nodes) for p in self.config.probes}
        out: List[EvaluationResult] = []
        for p in self.config.probes:
            res = raw[p.service_id]
            if res.status == "firing":
                root = self._find_unhealthy_upstream(p, raw)
                if root:
                    res.status, res.suppressed_by = "suppressed", root
                    res.reason = f"Suppressed by upstream dependency {root}"
            active = res.status in ("firing", "suppressed")
            self.storage.upsert_alert({
                "alert_id": f"svc:{p.service_id}:slo", "ts": now, "node_id": p.node_id, "service_id": p.service_id,
                "severity": res.severity if active else "ok", "rule": "slo_burn_rate", "message": res.reason,
                "suppressed_by": res.suppressed_by if active else None,
                "status": res.status if active else "resolved", "resolved_ts": None if active else now,
            })
            out.append(res)
        return out

    def _find_down_ancestor_node(self, node_id: str, down_always_on: Dict[str, bool]) -> Optional[str]:
        visited = {node_id}
        cur = self.config.nodes.get(node_id)
        root_down: Optional[str] = None
        while cur and cur.parent_node:
            parent = cur.parent_node
            if parent in visited:
                break
            visited.add(parent)
            if parent in down_always_on:
                root_down = parent
            cur = self.config.nodes.get(parent)
        return root_down

    def _find_unhealthy_upstream(self, probe: ProbeConfig, raw: Dict[str, EvaluationResult]) -> Optional[str]:
        pmap = {p.service_id: p for p in self.config.probes}
        visited, queue, candidate = set(), list(probe.depends_on), None
        while queue:
            dep = queue.pop(0)
            if dep in visited:
                continue
            visited.add(dep)
            if dep in raw and raw[dep].status in ("firing", "suppressed", "ephemeral_offline"):
                candidate = dep
            if dep in pmap and pmap[dep].depends_on:
                queue.extend(pmap[dep].depends_on)
        return candidate

    def _evaluate_probe(
        self, p: ProbeConfig, now: float, down_on: Dict[str, bool],
        eph_off: Dict[str, bool], suppressed_nodes: Optional[Dict[str, str]] = None,
    ) -> EvaluationResult:
        if p.node_id in eph_off:
            return EvaluationResult(p.service_id, p.node_id, "ephemeral_offline", "ok", 0.0, 0.0, f"node:{p.node_id}:ephemeral_offline", "Workstation sleeping/offline (expected)")
        if suppressed_nodes and p.node_id in suppressed_nodes:
            anc = suppressed_nodes[p.node_id]
            return EvaluationResult(p.service_id, p.node_id, "suppressed", "critical", 0.0, 0.0, f"node:{anc}:down", f"Suppressed: ancestor node {anc} is down")
        if p.node_id in down_on:
            return EvaluationResult(p.service_id, p.node_id, "suppressed", "critical", 0.0, 0.0, f"node:{p.node_id}:down", f"Suppressed: parent node {p.node_id} is down")

        pts_5m = self.storage.query_metrics(p.service_id, "probe_up", now - 300, now)
        pts_60m = self.storage.query_metrics(p.service_id, "probe_up", now - 3600, now)
        budget = max(1e-6, 1.0 - p.slo_target)
        burn_5m, burn_60m = self._burn_rate(pts_5m, budget), self._burn_rate(pts_60m, budget)

        latest_pt = pts_5m[-1] if pts_5m else (pts_60m[-1] if pts_60m else None)
        latest_up = latest_pt[1] if latest_pt is not None else 1.0
        if latest_pt is not None:
            latest_ts = latest_pt[0]
            if latest_ts > self._last_probe_ts.get(p.service_id, -1.0):
                self._last_probe_ts[p.service_id] = latest_ts
                if latest_up < 0.5:
                    self._fail_streaks[p.service_id] = self._fail_streaks.get(p.service_id, 0) + 1
                    self._ok_streaks[p.service_id] = 0
                else:
                    self._ok_streaks[p.service_id] = self._ok_streaks.get(p.service_id, 0) + 1
                    self._fail_streaks[p.service_id] = 0

        fs, oks = self._fail_streaks.get(p.service_id, 0), self._ok_streaks.get(p.service_id, 0)
        fast = burn_5m >= 14.4 and (burn_60m >= 1.0 or fs >= self.min_fail_streak)
        slow = burn_60m >= 3.0 and fs >= self.min_fail_streak
        is_firing = (oks < self.min_ok_streak) if self._active_firing.get(p.service_id, False) else ((fast or slow) and fs >= self.min_fail_streak)
        self._active_firing[p.service_id] = is_firing

        if is_firing:
            return EvaluationResult(p.service_id, p.node_id, "firing", "critical" if (fast or latest_up < 0.5) else "warning", round(burn_5m, 2), round(burn_60m, 2), reason=f"SLO burn_5m={burn_5m:.1f}x, burn_60m={burn_60m:.1f}x, fail_streak={fs}")
        return EvaluationResult(p.service_id, p.node_id, "healthy", "ok", round(burn_5m, 2), round(burn_60m, 2), reason="Within SLO error budget")

    @staticmethod
    def _burn_rate(pts: List[Tuple[float, float]], budget: float) -> float:
        return 0.0 if not pts else max(0.0, 1.0 - sum(v for _, v in pts) / len(pts)) / budget


@dataclass
class CircuitBreakerState:
    consecutive_failures: int = 0
    state: str = "CLOSED"
    last_attempt_ts: float = 0.0
    opened_ts: float = 0.0
    total_attempts: int = 0
    history: List[str] = field(default_factory=list)


class Remediator:
    """Guardrailed Tier 0/1/2 remediation controller with cooldown, persisted circuit breaker, and probe verify."""

    def __init__(
        self, config: SentinelConfig, storage: Storage, max_failures: int = 3,
        cooldown_sec: float = 15.0, verify_probes: int = 2, verify_interval_sec: float = 0.5,
        probe_runner: Optional[Callable[[ProbeConfig], bool]] = None,
        cmd_runner: Optional[Callable[[str, Optional[str]], int]] = None,
        notifier: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.config, self.storage = config, storage
        self.max_failures, self.cooldown_sec = max_failures, cooldown_sec
        self.verify_probes, self.verify_interval_sec = verify_probes, verify_interval_sec
        self._probe_runner = probe_runner
        self._cmd_runner = cmd_runner or self._default_cmd_runner
        self._notifier = notifier
        self._breakers: Dict[str, CircuitBreakerState] = {}
        self._log_alert_active: Dict[str, bool] = {}
        self._load_persisted_breakers()

    def _load_persisted_breakers(self) -> None:
        for row in self.storage.list_circuit_breakers():
            self._breakers[str(row["service_id"])] = CircuitBreakerState(
                consecutive_failures=int(row["consecutive_failures"]),
                state=str(row["state"]),
                last_attempt_ts=float(row["last_attempt_ts"]),
                opened_ts=float(row["opened_ts"]),
                total_attempts=int(row["total_attempts"]),
            )

    def _persist_breaker(self, service_id: str, b: CircuitBreakerState) -> None:
        self.storage.upsert_circuit_breaker(
            service_id, b.state, b.consecutive_failures, b.last_attempt_ts, b.opened_ts, b.total_attempts,
        )

    def get_breaker(self, service_id: str) -> CircuitBreakerState:
        return self._breakers.setdefault(service_id, CircuitBreakerState())

    def reset_breaker(self, service_id: str) -> None:
        self._breakers[service_id] = CircuitBreakerState()
        self.storage.delete_circuit_breaker(service_id)

    def process_evaluations(self, results: List[EvaluationResult], now_ts: Optional[float] = None) -> List[Dict[str, str]]:
        now = now_ts if now_ts is not None else time.time()
        pmap = {p.service_id: p for p in self.config.probes}
        actions: List[Dict[str, str]] = []
        for res in results:
            if res.status == "firing" and res.service_id in pmap:
                out = self.remediate_service(pmap[res.service_id], now)
                if out:
                    actions.append(out)
        return actions

    def process_log_watches(self, now_ts: Optional[float] = None) -> List[Dict[str, str]]:
        """Tier 0 edge-triggered read-only log size & tail-error alerting (delegates rotation to host logrotate)."""
        now = now_ts if now_ts is not None else time.time()
        actions: List[Dict[str, str]] = []
        for lw in self.config.log_watches:
            sz_pts = self.storage.query_metrics(lw.service_id, "log_size_mb", now - 120, now)
            err_pts = self.storage.query_metrics(lw.service_id, "log_tail_errors", now - 120, now)
            latest_mb = sz_pts[-1][1] if sz_pts else 0.0
            latest_err = int(err_pts[-1][1]) if err_pts else 0
            aid = f"log:{lw.watch_id}:health"
            was_active = self._log_alert_active.get(lw.watch_id, False)
            if latest_mb > lw.max_size_mb or latest_err > 0:
                parts = []
                if latest_mb > lw.max_size_mb:
                    parts.append(f"size {latest_mb:.2f}MB>{lw.max_size_mb}MB (delegate to host logrotate)")
                if latest_err > 0:
                    parts.append(f"{latest_err} error hits in last {lw.tail_lines} lines")
                msg = "; ".join(parts)
                self.storage.upsert_alert({"alert_id": aid, "ts": now, "node_id": lw.node_id, "service_id": lw.service_id, "severity": "warning", "rule": "log_watch_threshold", "message": msg, "status": "firing"})
                if not was_active:
                    self._log_alert_active[lw.watch_id] = True
                    self.storage.record_remediation(now, lw.node_id, lw.service_id, 0, "log_threshold_alert", "notified", detail=msg)
                    if self._notifier:
                        self._notifier(f"[LOG ALERT] {lw.service_id}@{lw.node_id} ({lw.watch_id}): {msg}")
                    actions.append({"service_id": lw.service_id, "action": "log_threshold_alert", "outcome": "notified"})
            elif sz_pts or err_pts:
                self.storage.upsert_alert({"alert_id": aid, "ts": now, "node_id": lw.node_id, "service_id": lw.service_id, "severity": "ok", "rule": "log_watch_threshold", "message": "Log within thresholds", "status": "resolved", "resolved_ts": now})
                if was_active:
                    self._log_alert_active[lw.watch_id] = False
                    if self._notifier:
                        self._notifier(f"[LOG RESOLVED] {lw.service_id}@{lw.node_id} ({lw.watch_id}): within thresholds")
        return actions

    def remediate_service(self, probe: ProbeConfig, now: float) -> Optional[Dict[str, str]]:
        if probe.tier >= 2 or (self.config.local_node_id and probe.node_id != self.config.local_node_id and probe.tier == 1):
            self.storage.record_remediation(now, probe.node_id, probe.service_id, 2, "advisory_alert", "awaiting_human", detail=f"Tier 2 advisory only. Suggested: {probe.restart_cmd or probe.service_id}")
            return {"service_id": probe.service_id, "action": "advisory_alert", "outcome": "awaiting_human"}
        if probe.tier == 0:
            self.storage.record_remediation(now, probe.node_id, probe.service_id, 0, "readonly_snapshot", "recorded", detail="Tier 0 read-only snapshot")
            return {"service_id": probe.service_id, "action": "readonly_snapshot", "outcome": "recorded"}

        b = self.get_breaker(probe.service_id)
        if b.state == "OPEN":
            self.storage.record_remediation(now, probe.node_id, probe.service_id, 1, "circuit_breaker_block", "escalated", detail=f"Circuit breaker OPEN after {b.consecutive_failures} failures.")
            return {"service_id": probe.service_id, "action": "circuit_breaker_block", "outcome": "escalated"}
        if b.last_attempt_ts > 0 and (now - b.last_attempt_ts) < self.cooldown_sec:
            return {"service_id": probe.service_id, "action": "cooldown_skip", "outcome": "skipped"}
        if not probe.restart_cmd:
            self.storage.record_remediation(now, probe.node_id, probe.service_id, 1, "no_restart_cmd", "skipped", detail="No restart_cmd configured")
            return None

        b.last_attempt_ts, b.total_attempts = now, b.total_attempts + 1
        t0 = time.monotonic()
        rc = self._cmd_runner(probe.restart_cmd, probe.workdir)
        verified = self._verify_recovery(probe) if rc == 0 else False
        dur_ms = round((time.monotonic() - t0) * 1000.0, 2)

        if rc == 0 and verified:
            b.consecutive_failures = 0
            b.history.append("succeeded")
            self._persist_breaker(probe.service_id, b)
            self.storage.record_remediation(now, probe.node_id, probe.service_id, 1, "restart_and_verify", "succeeded", dur_ms, f"Passed {self.verify_probes}/{self.verify_probes} semantic probes.")
            return {"service_id": probe.service_id, "action": "restart_and_verify", "outcome": "succeeded"}

        b.consecutive_failures += 1
        b.history.append("failed")
        tripped_now = False
        if b.consecutive_failures >= self.max_failures and b.state != "OPEN":
            b.state, b.opened_ts = "OPEN", now
            tripped_now = True
        self._persist_breaker(probe.service_id, b)
        self.storage.record_remediation(now, probe.node_id, probe.service_id, 1, "restart_and_verify", "failed", dur_ms, f"rc={rc}, verified={verified}, failures={b.consecutive_failures}/{self.max_failures}, breaker={b.state}")
        if tripped_now and self._notifier:
            self._notifier(f"[BREAKER OPEN] {probe.service_id}@{probe.node_id}: halted auto-remediation after {b.consecutive_failures} consecutive failures")
        return {"service_id": probe.service_id, "action": "restart_and_verify", "outcome": "failed"}

    def _verify_recovery(self, probe: ProbeConfig) -> bool:
        runner = self._probe_runner or self._default_probe_ok
        for i in range(self.verify_probes):
            if i > 0 and self.verify_interval_sec > 0:
                time.sleep(self.verify_interval_sec)
            if not runner(probe):
                return False
        return True

    @staticmethod
    def _default_probe_ok(probe: ProbeConfig) -> bool:
        from sentinel_core.runtime import run_probe
        return any(s["metric"] == "probe_up" and s["value"] >= 0.5 for s in run_probe(probe))

    @staticmethod
    def _default_cmd_runner(cmd: str, workdir: Optional[str]) -> int:
        try:
            return subprocess.run(cmd, shell=True, cwd=workdir or None, capture_output=True, text=True, timeout=30).returncode
        except (subprocess.TimeoutExpired, OSError):
            return -1


def _fmt_ts(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _recent_git_commits(repo_path: Optional[str], limit: int = 5) -> List[str]:
    if not repo_path or not Path(repo_path).exists():
        return []
    try:
        out = subprocess.check_output(["git", "-C", repo_path, "log", f"-n{limit}", "--oneline"], text=True, timeout=3, stderr=subprocess.DEVNULL)
        return [ln.strip() for ln in out.splitlines() if ln.strip()]
    except Exception:
        return []


def _call_llm_summary(api_base: str, api_key: str, model: str, deterministic_md: str) -> Optional[str]:
    req = urllib.request.Request(
        api_base.rstrip("/") + "/chat/completions",
        data=json.dumps({"model": model, "temperature": 0.2, "max_tokens": 300, "messages": [
            {"role": "system", "content": "You are a senior SRE. Write 3 Root Cause bullets and 2 Prevention Actions."},
            {"role": "user", "content": deterministic_md},
        ]}).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            choices = json.loads(resp.read().decode("utf-8")).get("choices") or []
            return str(choices[0]["message"]["content"]).strip() if choices else None
    except Exception:
        return None


def generate_rca_report(
    config: SentinelConfig, storage: Storage, service_id: str,
    incident_ts: Optional[float] = None, mttr_sec: Optional[float] = None, use_llm: bool = True,
) -> str:
    """Deterministic Markdown incident timeline RCA with optional LLM hypothesis."""
    now = incident_ts if incident_ts is not None else time.time()
    w0, w1 = now - 300.0, now + 120.0
    probe = next((p for p in config.probes if p.service_id == service_id), None)
    up_pts = storage.query_metrics(service_id, "probe_up", w0, w1)
    lat_pts = storage.query_metrics(service_id, "probe_latency_ms", w0, w1)
    mem_pts = storage.query_metrics("host", "host_mem_used_pct", w0, w1)
    log_sz = storage.query_metrics(service_id, "log_size_mb", w0, w1)
    log_err = storage.query_metric_details(service_id, "log_tail_errors", w0, w1)
    suppressed = sorted({a["service_id"] for a in storage.list_alerts(False) if a["ts"] >= w0 and a.get("suppressed_by") == service_id})
    rems = [r for r in storage.list_remediations(30) if r["service_id"] == service_id and r["ts"] >= w0]
    anomalous_traces = storage.query_anomalous_traces(
        service_id, w0, w1, slow_threshold_ms=config.trace_slow_threshold_ms, limit=5
    )
    commits = _recent_git_commits(probe.git_repo if probe else None)

    trace_lines = [
        f"- `trace_id={t['trace_id']}` status=**{t['status']}** duration=`{t['duration_ms']:.1f}ms` "
        f"spans={t['span_count']} bottleneck=`{t['slowest_span']}`"
        + (f" error=`{t['error_msg'][:120]}`" if t.get("error_msg") else "")
        for t in anomalous_traces
    ] or ["- No slow or error traces captured in window."]

    lines = [
        f"# Incident RCA: `{service_id}` (node: `{probe.node_id if probe else 'unknown'}`)", "",
        f"- **Incident Window**: `{_fmt_ts(w0)}` ~ `{_fmt_ts(now)}`",
        f"- **Measured MTTR**: `{f'{mttr_sec:.2f}s' if mttr_sec is not None else 'ongoing / unmeasured'}`",
        f"- **Suppressed Downstream Services**: {', '.join(f'`{s}`' for s in suppressed) or 'None'}", "",
        "## Telemetry Snapshot",
        f"- **Probe Availability**: {f'{(sum(v for _, v in up_pts)/len(up_pts))*100:.1f}% ({len(up_pts)} samples)' if up_pts else 'no samples'}",
        f"- **Peak Probe Latency**: {f'{max(v for _, v in lat_pts):.1f} ms' if lat_pts else 'n/a'}",
        f"- **Peak Host Memory**: {f'{max(v for _, v in mem_pts):.1f}%' if mem_pts else 'n/a'}",
        f"- **Peak Log Size**: {f'{max(v for _, v in log_sz):.2f} MB' if log_sz else 'n/a'}", "",
        "## Slow & Error Traces",
        *trace_lines, "",
        "## Recent Log Error Tail",
        *([f"- `{s['detail'][:180]}`" for s in log_err[:5]] or ["- No log error keywords captured in window."]),
        "", "## Remediation Timeline",
        *([f"- [{_fmt_ts(r['ts'])}] Tier {r['tier']} `{r['action']}` -> **{r['outcome']}** ({r['duration_ms']:.0f}ms): {r['detail']}" for r in rems[:5]] or ["- No automated remediation actions recorded."]),
        "", "## Recent Repository Changes",
        *([f"- `{c}`" for c in commits] or ["- No git repository configured or no recent commits."]),
    ]
    md = "\n".join(lines)
    if use_llm and config.llm_api_base:
        key = os.environ.get(config.llm_api_key_env, "").strip()
        if key:
            extra = _call_llm_summary(config.llm_api_base, key, config.llm_model, md)
            if extra:
                return md + "\n\n## AI-Assisted Hypothesis & Prevention\n" + extra
    return md
