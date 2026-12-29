"""Collectors (host, HTTP/TCP probes, log tail), SentinelAgent, and JSON+Prometheus ControlPlane."""

from __future__ import annotations

from collections import deque
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, urlparse
import urllib.error
import urllib.request

_MAX_POST_BODY_BYTES = 1_048_576  # 1 MiB hard cap on POST payloads


def _resolve_api_token(config: SentinelConfig) -> Optional[str]:
    tok = config.api_token or os.environ.get("SENTINEL_API_TOKEN", "")
    tok = tok.strip() if isinstance(tok, str) else ""
    return tok or None

from sentinel_core.engine import EvaluationResult, Remediator, SLOEngine, generate_rca_report
from sentinel_core.model import LogWatchConfig, ProbeConfig, RingBuffer, SentinelConfig, Storage
from sentinel_core.tracing import deterministic_sample, is_anomalous_span


def collect_host_metrics(node_id: str, now_ts: Optional[float] = None) -> List[Dict[str, Any]]:
    ts = now_ts if now_ts is not None else time.time()
    out: List[Dict[str, Any]] = []
    try:
        out.append({"ts": ts, "node_id": node_id, "service_id": "host", "metric": "host_load1", "value": round(os.getloadavg()[0], 3)})
    except OSError:
        pass
    try:
        st = os.statvfs("/")
        tot, avail = st.f_blocks * st.f_frsize, st.f_bavail * st.f_frsize
        if tot > 0:
            out.append({"ts": ts, "node_id": node_id, "service_id": "host", "metric": "host_disk_used_pct", "value": round(((tot - avail) / tot) * 100.0, 2)})
    except OSError:
        pass
    mem = _read_memory_used_pct()
    if mem is not None:
        out.append({"ts": ts, "node_id": node_id, "service_id": "host", "metric": "host_mem_used_pct", "value": round(mem, 2)})
    return out


def _read_memory_used_pct() -> Optional[float]:
    sys_name = platform.system()
    try:
        if sys_name == "Linux":
            mem = {ln.split(":")[0]: int(ln.split(":")[1].strip().split()[0]) for ln in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines() if ":" in ln}
            tot = mem.get("MemTotal", 0)
            return ((tot - mem.get("MemAvailable", mem.get("MemFree", 0))) / tot) * 100.0 if tot > 0 else None
        if sys_name == "Darwin":
            tot = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True, timeout=2).strip())
            vm = subprocess.check_output(["vm_stat"], text=True, timeout=2)
            m_ps = re.search(r"page size of (\d+) bytes", vm)
            ps = int(m_ps.group(1)) if m_ps else 4096
            pages = {k.strip(): int(v.strip().rstrip(".")) for ln in vm.splitlines() if ":" in ln for k, v in [ln.split(":", 1)] if v.strip().rstrip(".").isdigit()}
            used = (pages.get("Pages active", 0) + pages.get("Pages wired down", 0) + pages.get("Pages occupied by compressor", 0)) * ps
            return min(100.0, (used / tot) * 100.0) if tot > 0 else None
    except Exception:
        return None
    return None


def run_probe(probe: ProbeConfig, now_ts: Optional[float] = None) -> List[Dict[str, Any]]:
    """HTTP semantic probe (catches 500/hang) or TCP probe."""
    ts, up, t0 = (now_ts if now_ts is not None else time.time()), 0.0, time.monotonic()
    if probe.kind == "http":
        try:
            with urllib.request.urlopen(urllib.request.Request(probe.target, method="GET"), timeout=probe.timeout_sec) as r:
                up = 1.0 if 200 <= r.getcode() < 400 else 0.0
        except (urllib.error.URLError, urllib.error.HTTPError, socket.timeout, TimeoutError, OSError):
            up = 0.0
    elif probe.kind == "tcp":
        host, port = probe.target.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=probe.timeout_sec):
                up = 1.0
        except OSError:
            up = 0.0
    else:
        raise ValueError(f"Unsupported probe kind: {probe.kind}")
    return [
        {"ts": ts, "node_id": probe.node_id, "service_id": probe.service_id, "metric": "probe_up", "value": up},
        {"ts": ts, "node_id": probe.node_id, "service_id": probe.service_id, "metric": "probe_latency_ms", "value": round((time.monotonic() - t0) * 1000.0, 2)},
    ]


def check_log_watch(watch: LogWatchConfig, now_ts: Optional[float] = None) -> List[Dict[str, Any]]:
    """Read-only log size + last-N-lines error keyword check (no rotation)."""
    ts, p = (now_ts if now_ts is not None else time.time()), Path(watch.path)
    if not p.exists():
        return []
    try:
        size_mb = p.stat().st_size / (1024.0 * 1024.0)
        with open(p, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - 65536))
            chunk = f.read().decode("utf-8", errors="replace")
        tail = list(deque(chunk.splitlines(), maxlen=max(1, watch.tail_lines)))
    except OSError:
        return []
    hits = [ln.strip() for ln in tail if any(pat in ln for pat in watch.error_patterns)]
    return [
        {"ts": ts, "node_id": watch.node_id, "service_id": watch.service_id, "metric": "log_size_mb", "value": round(size_mb, 3)},
        {"ts": ts, "node_id": watch.node_id, "service_id": watch.service_id, "metric": "log_tail_errors", "value": float(len(hits)), "detail": hits[-1][:300] if hits else ""},
    ]


class SentinelAgent:
    """Zero-dependency edge Agent with bounded RingBuffer."""

    def __init__(self, config: SentinelConfig, node_id: str, server_url: Optional[str] = None) -> None:
        self.config, self.node_id = config, node_id
        self.server_url = (server_url or f"http://{config.server_host}:{config.server_port}").rstrip("/")
        self.metric_buffer: RingBuffer[Dict[str, Any]] = RingBuffer(capacity=config.agent_buffer_capacity)
        self._last_probe_run: Dict[str, float] = {}
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def collect_once(self, now_ts: Optional[float] = None, force: bool = False) -> int:
        ts = now_ts if now_ts is not None else time.time()
        metrics = collect_host_metrics(self.node_id, now_ts=ts)
        for p in self.config.probes:
            if p.node_id == self.node_id:
                last = self._last_probe_run.get(p.service_id)
                if force or last is None or (ts - last) >= max(0.0, float(p.interval_sec)):
                    metrics.extend(run_probe(p, now_ts=ts))
                    self._last_probe_run[p.service_id] = ts
        for lw in self.config.log_watches:
            if lw.node_id == self.node_id:
                metrics.extend(check_log_watch(lw, now_ts=ts))
        metrics.append({"ts": ts, "node_id": self.node_id, "service_id": "sentinel-agent", "metric": "agent_buffer_dropped_total", "value": float(self.metric_buffer.dropped_count)})
        self.metric_buffer.push_many(metrics)
        return len(metrics)

    def flush_once(self, max_batch: int = 200) -> bool:
        batch = self.metric_buffer.drain(max_batch)
        ncfg = self.config.nodes.get(self.node_id)
        payload = {"node_id": self.node_id, "role": ncfg.role if ncfg else "always_on", "ts": time.time(), "metrics": batch}
        headers = {"Content-Type": "application/json"}
        tok = _resolve_api_token(self.config)
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        req = urllib.request.Request(f"{self.server_url}/api/ingest", data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                if 200 <= resp.getcode() < 300:
                    return True
        except (urllib.error.URLError, socket.timeout, TimeoutError, OSError):
            pass
        self.metric_buffer.requeue_front(batch)
        return False

    def start_background(self, interval_sec: Optional[float] = None) -> None:
        step = float(interval_sec or self.config.agent_flush_interval_sec)
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.is_set():
                try:
                    self.collect_once()
                    self.flush_once()
                except Exception as exc:
                    print(f"[sentinel-agent] loop error: {exc}", file=sys.stderr)
                self._stop_event.wait(step)

        self._thread = threading.Thread(target=_loop, daemon=True, name=f"agent-{self.node_id}")
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=3.0)


class _ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def _esc(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


_PROM_META: Dict[str, Tuple[str, str]] = {
    "probe_up": ("Service semantic probe availability (1=up, 0=down)", "gauge"),
    "probe_latency_ms": ("Service probe latency in milliseconds", "gauge"),
    "host_mem_used_pct": ("Host memory usage percentage", "gauge"),
    "host_disk_used_pct": ("Host root disk usage percentage", "gauge"),
    "host_load1": ("Host 1-minute load average", "gauge"),
    "log_size_mb": ("Watched log file size in megabytes", "gauge"),
    "log_tail_errors": ("Error keyword hits in watched log tail", "gauge"),
}


_STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"


def build_webhook_payload(webhook_url: str, text: str) -> Dict[str, Any]:
    """Auto-format webhook JSON payload for Feishu/Lark vs generic Slack-style webhooks."""
    host = (urlparse(webhook_url).hostname or "").lower()
    if host.endswith("feishu.cn") or host.endswith("larksuite.com"):
        return {"msg_type": "text", "content": {"text": text}}
    return {"text": text}


class ControlPlane:
    """Headless JSON API + Prometheus /metrics Control Plane."""

    def __init__(self, config: SentinelConfig, storage: Optional[Storage] = None, remediator: Optional[Remediator] = None) -> None:
        self.config = config
        self.storage = storage or Storage(config.db_path)
        self.slo = SLOEngine(config, self.storage)
        self.remediator = remediator or Remediator(config, self.storage, notifier=self._notify_webhook)
        if self.remediator._notifier is None:
            self.remediator._notifier = self._notify_webhook
        self.last_evaluations: List[EvaluationResult] = []
        self._open_incidents: Dict[str, Tuple[str, float]] = {
            str(inc["service_id"]): (str(inc["incident_id"]), float(inc["opened_ts"]))
            for inc in self.storage.list_open_incidents()
        }
        self._down_nodes_notified: Set[str] = {
            str(a["node_id"]) for a in self.storage.list_alerts(active_only=True)
            if a.get("rule") == "node_heartbeat_timeout"
        }
        self._last_prune_ts = 0.0
        self._trace_stats: Dict[str, int] = {"ingested": 0, "dropped": 0, "anomalous": 0}
        self._trace_stats_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._eval_thread: Optional[threading.Thread] = None
        self._httpd: Optional[ThreadingHTTPServer] = None

    def ingest(self, payload: Dict[str, Any]) -> Dict[str, int]:
        now = float(payload.get("ts") or time.time())
        self.storage.upsert_node(str(payload["node_id"]), str(payload.get("role", "always_on")), now, status="online")
        return {"metrics_ingested": self.storage.insert_metrics(payload.get("metrics", []))}

    def ingest_traces(self, payload: Dict[str, Any]) -> Dict[str, int]:
        """Ingest spans with server-side Anomaly-First Sampling guardrail and bounded batch cap."""
        raw_spans = payload.get("spans")
        if not isinstance(raw_spans, list):
            raise ValueError("spans must be a list")
        pre_sampled = bool(payload.get("pre_sampled", False))
        slow_ms = float(self.config.trace_slow_threshold_ms)
        sample_rate = float(self.config.trace_normal_sample_rate)
        max_batch = max(1, int(self.config.trace_max_spans_per_ingest))

        anomalous_keep: List[Dict[str, Any]] = []
        normal_keep: List[Dict[str, Any]] = []
        dropped = 0
        for sp in raw_spans:
            if not isinstance(sp, dict) or not sp.get("span_id") or not sp.get("trace_id"):
                dropped += 1
                continue
            if "start_ts" not in sp:
                sp = dict(sp)
                sp["start_ts"] = time.time()
            if is_anomalous_span(sp, slow_ms):
                anomalous_keep.append(sp)
            elif pre_sampled or deterministic_sample(str(sp["trace_id"]), sample_rate):
                normal_keep.append(sp)
            else:
                dropped += 1

        # Always prioritize anomalous spans within batch cap; shed normal spans first if over cap.
        if len(anomalous_keep) >= max_batch:
            accepted = anomalous_keep[:max_batch]
            dropped += (len(anomalous_keep) - max_batch) + len(normal_keep)
            anomalous_count = len(accepted)
        else:
            rem = max_batch - len(anomalous_keep)
            accepted = anomalous_keep + normal_keep[:rem]
            dropped += max(0, len(normal_keep) - rem)
            anomalous_count = len(anomalous_keep)

        ingested = self.storage.insert_spans(accepted)
        with self._trace_stats_lock:
            self._trace_stats["ingested"] += ingested
            self._trace_stats["dropped"] += dropped
            self._trace_stats["anomalous"] += anomalous_count
        return {"spans_ingested": ingested, "spans_dropped": dropped, "anomalous_ingested": anomalous_count}

    def list_traces_api(
        self,
        service_id: Optional[str] = None,
        status: Optional[str] = None,
        min_duration_ms: Optional[float] = None,
        window: str = "24h",
        limit: int = 50,
    ) -> Dict[str, Any]:
        win_sec_map = {"1h": 3600, "6h": 21600, "24h": 86400, "7d": 604800}
        win = window if window in win_sec_map else "24h"
        since_ts = time.time() - win_sec_map[win]
        traces = self.storage.list_traces(
            service_id=service_id or None,
            status=status or None,
            min_duration_ms=min_duration_ms,
            since_ts=since_ts,
            limit=limit,
        )
        with self._trace_stats_lock:
            stats = dict(self._trace_stats)
        return {
            "window": win,
            "slow_threshold_ms": self.config.trace_slow_threshold_ms,
            "stats": stats,
            "traces": traces,
        }

    def run_evaluation_cycle(self, now_ts: Optional[float] = None) -> Dict[str, Any]:
        now = now_ts if now_ts is not None else time.time()
        evals = self.slo.evaluate_all(now_ts=now)
        self.last_evaluations = evals
        firing_nodes = {
            str(a["node_id"]) for a in self.storage.list_alerts(active_only=True)
            if a.get("rule") == "node_heartbeat_timeout"
        }
        for nid in sorted(firing_nodes - self._down_nodes_notified):
            self._notify_webhook(f"[NODE DOWN] {nid}: always_on heartbeat timeout")
        for nid in sorted(self._down_nodes_notified - firing_nodes):
            self._notify_webhook(f"[NODE RECOVERED] {nid}: heartbeat restored")
        self._down_nodes_notified = firing_nodes

        for ev in evals:
            if ev.status == "firing" and ev.service_id not in self._open_incidents:
                inc_id = f"inc:{ev.service_id}:{int(now * 1000)}"
                self._open_incidents[ev.service_id] = (inc_id, now)
                self.storage.upsert_incident({"incident_id": inc_id, "opened_ts": now, "node_id": ev.node_id, "service_id": ev.service_id, "trigger_rule": ev.reason, "status": "open"})
                self._notify_webhook(f"[FIRING] {ev.service_id}@{ev.node_id}: {ev.reason}")
            elif ev.status == "healthy" and ev.service_id in self._open_incidents:
                inc_id, opened = self._open_incidents.pop(ev.service_id)
                mttr = max(0.0, now - opened)
                rca_md = generate_rca_report(self.config, self.storage, ev.service_id, incident_ts=now, mttr_sec=mttr)
                self.storage.upsert_incident({"incident_id": inc_id, "opened_ts": opened, "resolved_ts": now, "node_id": ev.node_id, "service_id": ev.service_id, "trigger_rule": "slo_burn_rate", "mttr_sec": round(mttr, 2), "rca_markdown": rca_md, "status": "resolved"})
                self._notify_webhook(f"[RESOLVED] {ev.service_id}@{ev.node_id} MTTR={mttr:.2f}s")

        actions = self.remediator.process_evaluations(evals, now_ts=now) + self.remediator.process_log_watches(now_ts=now)
        if (now - self._last_prune_ts) > 3600:
            self.storage.prune_expired(now_ts=now, retention_days=self.config.raw_retention_days)
            self._last_prune_ts = now
        return {"evaluations": len(evals), "remediations": actions}

    def render_prometheus_metrics(self) -> str:
        lines: List[str] = []
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for row in self.storage.latest_metrics():
            if row["metric"] in _PROM_META:
                grouped.setdefault(row["metric"], []).append(row)
        for m, (ht, mt) in _PROM_META.items():
            rows = grouped.get(m, [])
            if not rows and m != "probe_up":
                continue
            lines.extend([f"# HELP sentinel_{m} {ht}", f"# TYPE sentinel_{m} {mt}"])
            lines.extend([f'sentinel_{m}{{node_id="{_esc(str(r["node_id"]))}",service_id="{_esc(str(r["service_id"]))}"}} {r["value"]}' for r in rows])
        firing = sum(1 for e in self.last_evaluations if e.status == "firing")
        supp = sum(1 for e in self.last_evaluations if e.status == "suppressed")
        with self._trace_stats_lock:
            t_stats = dict(self._trace_stats)
        lines.extend([
            "# HELP sentinel_alerts_firing Currently firing alerts", "# TYPE sentinel_alerts_firing gauge", f"sentinel_alerts_firing {firing}",
            "# HELP sentinel_alerts_suppressed Alerts suppressed by topology dependency", "# TYPE sentinel_alerts_suppressed gauge", f"sentinel_alerts_suppressed {supp}",
            "# HELP sentinel_traces_ingested_total Total trace spans ingested into SQLite", "# TYPE sentinel_traces_ingested_total counter", f"sentinel_traces_ingested_total {t_stats['ingested']}",
            "# HELP sentinel_traces_dropped_total Total trace spans sampled out or shed", "# TYPE sentinel_traces_dropped_total counter", f"sentinel_traces_dropped_total {t_stats['dropped']}",
            "# HELP sentinel_traces_anomalous_total Total slow/error trace spans retained", "# TYPE sentinel_traces_anomalous_total counter", f"sentinel_traces_anomalous_total {t_stats['anomalous']}",
            "# HELP sentinel_circuit_breaker_open Circuit breaker state (1=OPEN, 0=CLOSED)", "# TYPE sentinel_circuit_breaker_open gauge",
            *[f'sentinel_circuit_breaker_open{{service_id="{_esc(p.service_id)}"}} {1 if self.remediator.get_breaker(p.service_id).state == "OPEN" else 0}' for p in self.config.probes],
        ])
        return "\n".join(lines) + "\n"

    def get_metrics_series(self, window: str = "1h", now_ts: Optional[float] = None) -> Dict[str, Any]:
        """Return downsampled trend series for the dashboard over a fixed time window."""
        windows: Dict[str, Tuple[int, int]] = {
            "1h": (3600, 30),
            "6h": (21600, 180),
            "24h": (86400, 720),
        }
        win = window if window in windows else "1h"
        window_sec, bucket_sec = windows[win]
        now = float(now_ts) if now_ts is not None else time.time()
        since_ts = now - window_sec
        rows = self.storage.query_series(
            ["host_mem_used_pct", "host_load1", "probe_latency_ms", "probe_up"],
            since_ts,
            bucket_sec,
        )
        host_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        latency_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        avail_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for row in rows:
            metric, node_id, service_id = row["metric"], row["node_id"], row["service_id"]
            ts, val = row["bucket_ts"], row["value"]
            if metric in ("host_mem_used_pct", "host_load1"):
                key = (node_id, metric)
                if key not in host_map:
                    host_map[key] = {
                        "series_id": f"{node_id}:{metric}",
                        "node_id": node_id,
                        "metric": metric,
                        "points": [],
                    }
                host_map[key]["points"].append([ts, round(val, 2)])
            elif metric == "probe_latency_ms":
                key = (service_id, node_id)
                if key not in latency_map:
                    latency_map[key] = {
                        "series_id": f"{service_id}@{node_id}",
                        "service_id": service_id,
                        "node_id": node_id,
                        "points": [],
                    }
                latency_map[key]["points"].append([ts, round(val, 2)])
            elif metric == "probe_up":
                key = (service_id, node_id)
                if key not in avail_map:
                    avail_map[key] = {
                        "series_id": f"{service_id}@{node_id}",
                        "service_id": service_id,
                        "node_id": node_id,
                        "points": [],
                    }
                avail_map[key]["points"].append([ts, round(val * 100.0, 2)])
        return {
            "window": win,
            "bucket_sec": bucket_sec,
            "since_ts": since_ts,
            "now_ts": now,
            "host": sorted(host_map.values(), key=lambda s: s["series_id"]),
            "latency_ms": sorted(latency_map.values(), key=lambda s: s["series_id"]),
            "availability_pct": sorted(avail_map.values(), key=lambda s: s["series_id"]),
        }

    _LOG_LEVEL_TOKENS: Dict[str, Tuple[str, ...]] = {
        "ERROR": ("error", "critical", "traceback", "exception"),
        "WARN": ("warn", "warning"),
        "INFO": ("info",),
    }

    def get_logs_tail(
        self,
        watch_id: Optional[str] = None,
        query: str = "",
        level: str = "",
        limit: int = 100,
    ) -> Dict[str, Any]:
        """Read-only whitelisted bounded log tail (last 65536 bytes, whitespace-safe)."""
        watches_cfg = {w.watch_id: w for w in self.config.log_watches}
        local_nid = self.config.local_node_id
        watches_info: List[Dict[str, Any]] = []
        for w in self.config.log_watches:
            is_remote = bool(local_nid and w.node_id != local_nid)
            if is_remote:
                ex, sz = False, 0.0
            else:
                p = Path(w.path)
                try:
                    ex, sz = p.exists(), (p.stat().st_size / (1024.0 * 1024.0) if p.exists() else 0.0)
                except OSError:
                    ex, sz = False, 0.0
            watches_info.append({
                "watch_id": w.watch_id,
                "node_id": w.node_id,
                "service_id": w.service_id,
                "exists": bool(ex),
                "size_mb": round(float(sz), 3),
            })

        if not watch_id:
            if not watches_cfg:
                return {
                    "watch_id": None,
                    "watches": [],
                    "exists": False,
                    "size_mb": 0.0,
                    "truncated": False,
                    "matched_count": 0,
                    "lines": [],
                    "fallback_summary": None,
                }
            watch_id = next(iter(watches_cfg))
        if watch_id not in watches_cfg:
            raise ValueError("unknown watch_id")
        watch = watches_cfg[watch_id]

        try:
            lim = int(limit)
        except (TypeError, ValueError):
            lim = 100
        lim = max(1, min(500, lim))

        is_remote_watch = bool(local_nid and watch.node_id != local_nid)
        p = Path(watch.path)
        exists = False if is_remote_watch else p.exists()
        size_bytes = 0
        try:
            if exists:
                size_bytes = p.stat().st_size
        except OSError:
            exists = False
        size_mb = round(size_bytes / (1024.0 * 1024.0), 3)
        truncated = size_bytes > 65536

        lines: List[str] = []
        matched_count = 0
        if exists:
            try:
                with open(p, "rb") as f:
                    f.seek(0, os.SEEK_END)
                    total = f.tell()
                    f.seek(max(0, total - 65536))
                    chunk = f.read(65536).decode("utf-8", errors="replace")
                raw_lines = chunk.splitlines()
            except OSError:
                raw_lines = []
            lvl = str(level or "").strip().upper()
            tokens = self._LOG_LEVEL_TOKENS.get(lvl)
            q = str(query or "").strip().lower()
            matched: List[str] = []
            for ln in raw_lines:
                low = ln.lower()
                if tokens and not any(tok in low for tok in tokens):
                    continue
                if q and q not in low:
                    continue
                matched.append(ln)
            matched_count = len(matched)
            lines = matched[-lim:]

        fallback_summary: Optional[Dict[str, Any]] = None
        if not exists:
            candidates = [
                row for row in self.storage.latest_metrics()
                if row.get("service_id") == watch.service_id
                and row.get("metric") in ("log_size_mb", "log_tail_errors")
            ]
            if candidates:
                latest = max(candidates, key=lambda r: float(r.get("ts", 0.0)))
                fallback_summary = {
                    "ts": latest.get("ts"),
                    "node_id": latest.get("node_id"),
                    "service_id": latest.get("service_id"),
                    "metric": latest.get("metric"),
                    "value": latest.get("value"),
                    "detail": latest.get("detail", ""),
                }

        return {
            "watch_id": watch.watch_id,
            "watches": watches_info,
            "exists": bool(exists),
            "size_mb": size_mb,
            "truncated": bool(truncated),
            "matched_count": matched_count,
            "lines": lines,
            "fallback_summary": fallback_summary,
        }

    def status_snapshot(self) -> Dict[str, Any]:
        return {
            "nodes": self.storage.list_nodes(),
            "evaluations": [e.__dict__ for e in self.last_evaluations],
            "breakers": {p.service_id: self.remediator.get_breaker(p.service_id).state for p in self.config.probes},
            "remediations": self.storage.list_remediations(limit=30),
        }

    def _notify_webhook(self, text: str) -> None:
        url = self.config.webhook_url
        if not url:
            return

        def _send() -> None:
            try:
                payload = build_webhook_payload(url, text)
                req = urllib.request.Request(url, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=2.0):
                    pass
            except Exception:
                pass

        threading.Thread(target=_send, daemon=True, name="webhook-dispatch").start()

    def start_http(self, host: Optional[str] = None, port: Optional[int] = None, eval_interval_sec: float = 5.0) -> ThreadingHTTPServer:
        cp = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _send(self, code: int, body: bytes, ctype: str) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _json(self, code: int, data: Any) -> None:
                self._send(code, json.dumps(data, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

            def _check_auth(self) -> bool:
                tok = _resolve_api_token(cp.config)
                if not tok:
                    return True
                hdr = self.headers.get("Authorization", "")
                if hdr.startswith("Bearer ") and hmac.compare_digest(hdr[7:], tok):
                    return True
                self._json(401, {"error": "unauthorized"})
                return False

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                if parsed.path == "/":
                    if _STATIC_INDEX.exists():
                        self._send(200, _STATIC_INDEX.read_bytes(), "text/html; charset=utf-8")
                    else:
                        self._json(200, {"status": "ok", "service": "sentinel-lite"})
                    return
                if parsed.path == "/health":
                    self._json(200, {"status": "ok", "service": "sentinel-lite"})
                    return
                if parsed.path.startswith("/api/") or parsed.path == "/metrics":
                    if not self._check_auth():
                        return
                if parsed.path == "/api/status":
                    self._json(200, cp.status_snapshot())
                elif parsed.path == "/api/alerts":
                    self._json(200, {"alerts": cp.storage.list_alerts(active_only=parse_qs(parsed.query).get("active", ["0"])[0] == "1")})
                elif parsed.path == "/api/incidents":
                    self._json(200, {"incidents": cp.storage.list_incidents()})
                elif parsed.path == "/api/metrics/series":
                    win = parse_qs(parsed.query).get("window", ["1h"])[0]
                    self._json(200, cp.get_metrics_series(win))
                elif parsed.path == "/api/logs/tail":
                    qs = parse_qs(parsed.query)
                    wid = qs.get("watch_id", [None])[0]
                    qstr = qs.get("q", [""])[0]
                    lvl = qs.get("level", ["ALL"])[0]
                    try:
                        lim = int(qs.get("limit", ["100"])[0])
                    except (TypeError, ValueError):
                        lim = 100
                    try:
                        self._json(200, cp.get_logs_tail(watch_id=wid, query=qstr, level=lvl, limit=lim))
                    except ValueError:
                        self._json(404, {"error": "unknown watch_id"})
                elif parsed.path == "/api/traces":
                    qs = parse_qs(parsed.query)
                    svc = qs.get("service_id", [""])[0] or None
                    st = qs.get("status", [""])[0] or None
                    win = qs.get("window", ["24h"])[0]
                    try:
                        min_dur = float(qs["min_duration_ms"][0]) if "min_duration_ms" in qs and qs["min_duration_ms"][0] else None
                    except ValueError:
                        min_dur = None
                    try:
                        lim = int(qs.get("limit", ["50"])[0])
                    except ValueError:
                        lim = 50
                    self._json(200, cp.list_traces_api(service_id=svc, status=st, min_duration_ms=min_dur, window=win, limit=lim))
                elif parsed.path == "/api/traces/detail":
                    qs = parse_qs(parsed.query)
                    tid = (qs.get("trace_id", [""])[0] or "").strip()
                    if not tid:
                        self._json(400, {"error": "missing_trace_id"})
                    else:
                        spans = cp.storage.get_trace_spans(tid)
                        if not spans:
                            self._json(404, {"error": "trace_not_found"})
                        else:
                            self._json(200, {"trace_id": tid, "spans": spans})
                elif parsed.path == "/metrics":
                    self._send(200, cp.render_prometheus_metrics().encode("utf-8"), "text/plain; version=0.0.4; charset=utf-8")
                else:
                    self._json(404, {"error": "not_found"})

            def do_POST(self) -> None:
                p = urlparse(self.path).path
                if p.startswith("/api/"):
                    if not self._check_auth():
                        return
                try:
                    n = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    self._json(400, {"error": "invalid_content_length"})
                    return
                if n > _MAX_POST_BODY_BYTES:
                    self._json(413, {"error": "payload_too_large"})
                    return
                try:
                    data = json.loads((self.rfile.read(n) if n > 0 else b"{}").decode("utf-8"))
                except Exception:
                    self._json(400, {"error": "invalid_json"})
                    return
                p = urlparse(self.path).path
                if p == "/api/ingest":
                    if not isinstance(data, dict) or not data.get("node_id"):
                        self._json(400, {"error": "missing_node_id"})
                        return
                    self._json(200, cp.ingest(data))
                elif p == "/api/traces/ingest":
                    if not isinstance(data, dict) or not isinstance(data.get("spans"), list):
                        self._json(400, {"error": "missing_spans_list"})
                        return
                    try:
                        self._json(200, cp.ingest_traces(data))
                    except ValueError as exc:
                        self._json(400, {"error": str(exc)})
                elif p == "/api/rca/generate":
                    svc = str(data.get("service_id", ""))
                    self._json(200, {"service_id": svc, "rca_markdown": generate_rca_report(cp.config, cp.storage, svc)})
                elif p == "/api/breaker/reset":
                    svc = str(data.get("service_id", ""))
                    cp.remediator.reset_breaker(svc)
                    self._json(200, {"service_id": svc, "breaker": "CLOSED"})
                else:
                    self._json(404, {"error": "not_found"})

        self._httpd = _ReusableHTTPServer((host or self.config.server_host, port if port is not None else self.config.server_port), Handler)
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.is_set():
                try:
                    self.run_evaluation_cycle()
                except Exception as exc:
                    print(f"[sentinel-cp] eval loop error: {exc}", file=sys.stderr)
                self._stop_event.wait(eval_interval_sec)

        self._eval_thread = threading.Thread(target=_loop, daemon=True, name="slo-eval")
        self._eval_thread.start()
        return self._httpd

    def stop_http(self) -> None:
        self._stop_event.set()
        if self._httpd:
            self._httpd.shutdown()
            self._httpd.server_close()
        if self._eval_thread:
            self._eval_thread.join(timeout=3.0)
