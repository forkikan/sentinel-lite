"""Config schema, bounded RingBuffer, and lean SQLite WAL (7d TTL) storage."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Deque, Dict, Generic, List, Optional, Tuple, TypeVar, Union

T = TypeVar("T")
VALID_NODE_ROLES = ("always_on", "ephemeral_workstation")
VALID_PROBE_KINDS = ("http", "tcp")
VALID_TIERS = (0, 1, 2)


@dataclass
class NodeConfig:
    node_id: str
    role: str = "always_on"
    heartbeat_timeout_sec: int = 45
    parent_node: Optional[str] = None


@dataclass
class ProbeConfig:
    service_id: str
    node_id: str
    kind: str  # "http" | "tcp"
    target: str
    interval_sec: float = 10.0
    timeout_sec: float = 3.0
    depends_on: List[str] = field(default_factory=list)
    slo_target: float = 0.99
    tier: int = 1  # 0=readonly, 1=auto-remediate+verify, 2=advisory-only
    restart_cmd: Optional[str] = None
    workdir: Optional[str] = None
    git_repo: Optional[str] = None


@dataclass
class LogWatchConfig:
    watch_id: str
    node_id: str
    service_id: str
    path: str
    max_size_mb: float = 20.0
    tail_lines: int = 50
    error_patterns: List[str] = field(default_factory=lambda: ["ERROR", "CRITICAL", "Traceback", "Exception"])
    tier: int = 0


@dataclass
class SentinelConfig:
    server_host: str = "127.0.0.1"
    server_port: int = 8799
    db_path: str = "sentinel.db"
    raw_retention_days: int = 7
    agent_buffer_capacity: int = 1000
    agent_flush_interval_sec: int = 5
    webhook_url: Optional[str] = None
    llm_api_base: Optional[str] = None
    llm_api_key_env: str = "SENTINEL_LLM_API_KEY"
    llm_model: str = "gpt-4o-mini"
    nodes: Dict[str, NodeConfig] = field(default_factory=dict)
    probes: List[ProbeConfig] = field(default_factory=list)
    log_watches: List[LogWatchConfig] = field(default_factory=list)
    local_node_id: Optional[str] = None
    api_token: Optional[str] = None
    trace_slow_threshold_ms: float = 500.0
    trace_normal_sample_rate: float = 0.05
    trace_max_spans_per_ingest: int = 500


def _check_dag_acyclic(edges: Dict[str, List[str]], label: str) -> None:
    state: Dict[str, int] = {}

    def _dfs(node: str) -> None:
        state[node] = 1
        for nxt in edges.get(node, []):
            st = state.get(nxt, 0)
            if st == 1:
                raise ValueError(f"Cycle detected in {label} involving {node!r} -> {nxt!r}")
            if st == 0 and nxt in edges:
                _dfs(nxt)
        state[node] = 2

    for k in edges:
        if state.get(k, 0) == 0:
            _dfs(k)


def load_config(path: Union[str, Path]) -> SentinelConfig:
    raw: Dict[str, Any] = json.loads(Path(path).read_text(encoding="utf-8"))
    local_node_id = raw.get("local_node_id")
    api_token = raw.get("api_token")
    nodes: Dict[str, NodeConfig] = {}
    for n in raw.get("nodes", []):
        role = n.get("role", "always_on")
        if role not in VALID_NODE_ROLES:
            raise ValueError(f"Invalid node role {role!r}")
        nodes[n["node_id"]] = NodeConfig(
            n["node_id"], role, int(n.get("heartbeat_timeout_sec", 45)), n.get("parent_node")
        )
    probes: List[ProbeConfig] = []
    for pr in raw.get("probes", []):
        kind, tier = pr["kind"], int(pr.get("tier", 1))
        if kind not in VALID_PROBE_KINDS:
            raise ValueError(f"Invalid probe kind {kind!r} (only http/tcp)")
        if tier not in VALID_TIERS:
            raise ValueError(f"Invalid tier {tier}")
        if local_node_id and pr["node_id"] != local_node_id and tier == 1 and pr.get("restart_cmd"):
            raise ValueError(
                f"Remote probe {pr['service_id']!r} on node {pr['node_id']!r} cannot use tier=1 restart_cmd "
                f"(local_node_id={local_node_id!r}); use tier=2 advisory-only"
            )
        probes.append(
            ProbeConfig(
                pr["service_id"], pr["node_id"], kind, pr["target"],
                float(pr.get("interval_sec", 10.0)), float(pr.get("timeout_sec", 3.0)),
                list(pr.get("depends_on", [])), float(pr.get("slo_target", 0.99)),
                tier, pr.get("restart_cmd"), pr.get("workdir"), pr.get("git_repo"),
            )
        )
    _check_dag_acyclic({nid: ([n.parent_node] if n.parent_node else []) for nid, n in nodes.items()}, "node parent_node")
    _check_dag_acyclic({p.service_id: list(p.depends_on) for p in probes}, "probe depends_on")
    log_watches: List[LogWatchConfig] = []
    for lw in raw.get("log_watches", []):
        tier = int(lw.get("tier", 0))
        if tier not in VALID_TIERS:
            raise ValueError(f"Invalid tier {tier}")
        log_watches.append(
            LogWatchConfig(
                lw["watch_id"], lw["node_id"], lw["service_id"], lw["path"],
                float(lw.get("max_size_mb", 20.0)), int(lw.get("tail_lines", 50)),
                list(lw.get("error_patterns", ["ERROR", "CRITICAL", "Traceback", "Exception"])), tier,
            )
        )
    return SentinelConfig(
        str(raw.get("server_host", "127.0.0.1")), int(raw.get("server_port", 8799)),
        str(raw.get("db_path", "sentinel.db")), int(raw.get("raw_retention_days", 7)),
        int(raw.get("agent_buffer_capacity", 1000)), int(raw.get("agent_flush_interval_sec", 5)),
        raw.get("webhook_url"), raw.get("llm_api_base"),
        str(raw.get("llm_api_key_env", "SENTINEL_LLM_API_KEY")), str(raw.get("llm_model", "gpt-4o-mini")),
        nodes, probes, log_watches, local_node_id=local_node_id, api_token=api_token,
        trace_slow_threshold_ms=float(raw.get("trace_slow_threshold_ms", 500.0)),
        trace_normal_sample_rate=float(raw.get("trace_normal_sample_rate", 0.05)),
        trace_max_spans_per_ingest=int(raw.get("trace_max_spans_per_ingest", 500)),
    )


class RingBuffer(Generic[T]):
    """Thread-safe bounded ring buffer that evicts oldest items to prevent agent OOM."""

    def __init__(self, capacity: int = 1000) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._buf: Deque[T] = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self._dropped = 0

    @property
    def dropped_count(self) -> int:
        with self._lock:
            return self._dropped

    def __len__(self) -> int:
        with self._lock:
            return len(self._buf)

    def push_many(self, items: List[T]) -> int:
        evicted = 0
        with self._lock:
            for item in items:
                if len(self._buf) >= self._capacity:
                    self._dropped += 1
                    evicted += 1
                self._buf.append(item)
        return evicted

    def drain(self, max_items: int = 200) -> List[T]:
        if max_items <= 0:
            return []
        with self._lock:
            return [self._buf.popleft() for _ in range(min(max_items, len(self._buf)))]

    def requeue_front(self, items: List[T]) -> int:
        dropped = 0
        with self._lock:
            for item in reversed(items):
                if len(self._buf) >= self._capacity:
                    self._dropped += 1
                    dropped += 1
                else:
                    self._buf.appendleft(item)
        return dropped


SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY, role TEXT NOT NULL DEFAULT 'always_on',
    last_seen REAL NOT NULL, status TEXT NOT NULL DEFAULT 'online'
);
CREATE TABLE IF NOT EXISTS metrics_raw (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, node_id TEXT NOT NULL,
    service_id TEXT NOT NULL, metric TEXT NOT NULL, value REAL NOT NULL, detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_metrics_lookup ON metrics_raw(service_id, metric, ts);
CREATE INDEX IF NOT EXISTS idx_metrics_ts ON metrics_raw(ts);
CREATE TABLE IF NOT EXISTS alerts (
    alert_id TEXT PRIMARY KEY, ts REAL NOT NULL, node_id TEXT NOT NULL, service_id TEXT NOT NULL,
    severity TEXT NOT NULL, rule TEXT NOT NULL, message TEXT NOT NULL,
    suppressed_by TEXT, status TEXT NOT NULL DEFAULT 'firing', resolved_ts REAL
);
CREATE TABLE IF NOT EXISTS remediation_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, node_id TEXT NOT NULL, service_id TEXT NOT NULL,
    tier INTEGER NOT NULL, action TEXT NOT NULL, outcome TEXT NOT NULL,
    duration_ms REAL NOT NULL DEFAULT 0.0, detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS incidents (
    incident_id TEXT PRIMARY KEY, opened_ts REAL NOT NULL, resolved_ts REAL, node_id TEXT NOT NULL,
    service_id TEXT NOT NULL, trigger_rule TEXT NOT NULL, mttr_sec REAL,
    rca_markdown TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'open'
);
CREATE TABLE IF NOT EXISTS circuit_breakers (
    service_id TEXT PRIMARY KEY, state TEXT NOT NULL DEFAULT 'CLOSED',
    consecutive_failures INTEGER NOT NULL DEFAULT 0, last_attempt_ts REAL NOT NULL DEFAULT 0.0,
    opened_ts REAL NOT NULL DEFAULT 0.0, total_attempts INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS spans (
    span_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL, parent_span_id TEXT NOT NULL DEFAULT '',
    node_id TEXT NOT NULL, service_id TEXT NOT NULL, name TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'internal', start_ts REAL NOT NULL, duration_ms REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'ok', error_msg TEXT NOT NULL DEFAULT '',
    attributes_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_spans_trace ON spans(trace_id, start_ts);
CREATE INDEX IF NOT EXISTS idx_spans_svc_ts ON spans(service_id, start_ts);
CREATE INDEX IF NOT EXISTS idx_spans_ts ON spans(start_ts);
"""


class Storage:
    """Thread-safe SQLite WAL storage with 7-day TTL pruning."""

    def __init__(self, db_path: Union[str, Path]) -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)

    def get_journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
        return str(row[0]) if row else ""

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def upsert_node(self, node_id: str, role: str, last_seen: float, status: str = "online") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO nodes(node_id, role, last_seen, status) VALUES (?,?,?,?) "
                "ON CONFLICT(node_id) DO UPDATE SET role=excluded.role, last_seen=excluded.last_seen, status=excluded.status",
                (node_id, role, last_seen, status),
            )
            self._conn.commit()

    def list_nodes(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM nodes ORDER BY node_id").fetchall()]

    def insert_metrics(self, samples: List[Dict[str, Any]]) -> int:
        if not samples:
            return 0
        rows = [(float(s["ts"]), str(s["node_id"]), str(s.get("service_id", "host")), str(s["metric"]), float(s["value"]), str(s.get("detail", ""))[:400]) for s in samples]
        with self._lock:
            self._conn.executemany("INSERT INTO metrics_raw(ts,node_id,service_id,metric,value,detail) VALUES (?,?,?,?,?,?)", rows)
            self._conn.commit()
        return len(rows)

    def query_metrics(self, service_id: str, metric: str, since_ts: float, until_ts: Optional[float] = None) -> List[Tuple[float, float]]:
        until = until_ts if until_ts is not None else time.time() + 1.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, value FROM metrics_raw WHERE service_id=? AND metric=? AND ts>=? AND ts<=? ORDER BY ts ASC",
                (service_id, metric, since_ts, until),
            ).fetchall()
        return [(float(r["ts"]), float(r["value"])) for r in rows]

    def query_series(self, metrics: List[str], since_ts: float, bucket_sec: int, max_points: int = 120) -> List[Dict[str, Any]]:
        """Aggregate metrics into time buckets directly in SQLite, keeping the latest max_points buckets per series."""
        if not metrics or bucket_sec <= 0 or max_points <= 0:
            return []
        placeholders = ",".join("?" for _ in metrics)
        sql = f"""
        SELECT metric, node_id, service_id, bucket_ts, avg_value FROM (
            SELECT metric, node_id, service_id,
                   CAST(ts / ? AS INTEGER) * ? AS bucket_ts,
                   AVG(value) AS avg_value,
                   ROW_NUMBER() OVER (
                       PARTITION BY metric, node_id, service_id
                       ORDER BY CAST(ts / ? AS INTEGER) DESC
                   ) AS rn
            FROM metrics_raw
            WHERE metric IN ({placeholders}) AND ts >= ?
            GROUP BY metric, node_id, service_id, CAST(ts / ? AS INTEGER)
        )
        WHERE rn <= ?
        ORDER BY metric, node_id, service_id, bucket_ts ASC
        """
        params: List[Any] = [bucket_sec, bucket_sec, bucket_sec, *metrics, since_ts, bucket_sec, max_points]
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "metric": str(r["metric"]),
                "node_id": str(r["node_id"]),
                "service_id": str(r["service_id"]),
                "bucket_ts": int(r["bucket_ts"]),
                "value": float(r["avg_value"]),
            }
            for r in rows
        ]

    def query_metric_details(self, service_id: str, metric: str, since_ts: float, until_ts: Optional[float] = None) -> List[Dict[str, Any]]:
        until = until_ts if until_ts is not None else time.time() + 1.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, value, detail FROM metrics_raw WHERE service_id=? AND metric=? AND ts>=? AND ts<=? AND detail!='' ORDER BY ts DESC LIMIT 10",
                (service_id, metric, since_ts, until),
            ).fetchall()
        return [dict(r) for r in rows]

    def latest_metrics(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT m.* FROM metrics_raw m INNER JOIN (SELECT node_id,service_id,metric,MAX(id) AS max_id FROM metrics_raw GROUP BY node_id,service_id,metric) l ON m.id=l.max_id ORDER BY m.node_id,m.service_id,m.metric"
            ).fetchall()
        return [dict(r) for r in rows]

    def upsert_alert(self, a: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO alerts(alert_id,ts,node_id,service_id,severity,rule,message,suppressed_by,status,resolved_ts) VALUES (?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(alert_id) DO UPDATE SET ts=excluded.ts,severity=excluded.severity,message=excluded.message,suppressed_by=excluded.suppressed_by,status=excluded.status,resolved_ts=excluded.resolved_ts",
                (a["alert_id"], float(a["ts"]), a["node_id"], a["service_id"], a["severity"], a["rule"], a["message"], a.get("suppressed_by"), a.get("status", "firing"), a.get("resolved_ts")),
            )
            self._conn.commit()

    def list_alerts(self, active_only: bool = False) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM alerts" + (" WHERE status='firing'" if active_only else "") + " ORDER BY ts DESC LIMIT 200"
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql).fetchall()]

    def record_remediation(self, ts: float, node_id: str, service_id: str, tier: int, action: str, outcome: str, duration_ms: float = 0.0, detail: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO remediation_events(ts,node_id,service_id,tier,action,outcome,duration_ms,detail) VALUES (?,?,?,?,?,?,?,?)",
                (ts, node_id, service_id, tier, action, outcome, duration_ms, detail),
            )
            self._conn.commit()

    def list_remediations(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM remediation_events ORDER BY ts DESC LIMIT ?", (limit,)).fetchall()]

    def upsert_incident(self, inc: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO incidents(incident_id,opened_ts,resolved_ts,node_id,service_id,trigger_rule,mttr_sec,rca_markdown,status) VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(incident_id) DO UPDATE SET resolved_ts=excluded.resolved_ts,mttr_sec=excluded.mttr_sec,rca_markdown=excluded.rca_markdown,status=excluded.status",
                (inc["incident_id"], float(inc["opened_ts"]), inc.get("resolved_ts"), inc["node_id"], inc["service_id"], inc["trigger_rule"], inc.get("mttr_sec"), inc.get("rca_markdown", ""), inc.get("status", "open")),
            )
            self._conn.commit()

    def list_incidents(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM incidents ORDER BY opened_ts DESC LIMIT ?", (limit,)).fetchall()]

    def list_open_incidents(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM incidents WHERE status='open' ORDER BY opened_ts ASC").fetchall()]

    def upsert_circuit_breaker(
        self, service_id: str, state: str, consecutive_failures: int,
        last_attempt_ts: float, opened_ts: float, total_attempts: int,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO circuit_breakers(service_id,state,consecutive_failures,last_attempt_ts,opened_ts,total_attempts) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(service_id) DO UPDATE SET state=excluded.state,consecutive_failures=excluded.consecutive_failures,"
                "last_attempt_ts=excluded.last_attempt_ts,opened_ts=excluded.opened_ts,total_attempts=excluded.total_attempts",
                (service_id, state, int(consecutive_failures), float(last_attempt_ts), float(opened_ts), int(total_attempts)),
            )
            self._conn.commit()

    def list_circuit_breakers(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM circuit_breakers ORDER BY service_id").fetchall()]

    def delete_circuit_breaker(self, service_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM circuit_breakers WHERE service_id=?", (service_id,))
            self._conn.commit()

    def insert_spans(self, spans: List[Dict[str, Any]]) -> int:
        if not spans:
            return 0
        rows = []
        for sp in spans:
            attrs = sp.get("attributes")
            if isinstance(attrs, str):
                attrs_json = attrs[:1000]
            else:
                try:
                    attrs_json = json.dumps(attrs or {}, ensure_ascii=False)[:1000]
                except Exception:
                    attrs_json = "{}"
            rows.append((
                str(sp["span_id"]),
                str(sp["trace_id"]),
                str(sp.get("parent_span_id", "")),
                str(sp.get("node_id", "unknown")),
                str(sp.get("service_id", "unknown")),
                str(sp.get("name", "span"))[:120],
                str(sp.get("kind", "internal"))[:32],
                float(sp["start_ts"]),
                max(0.0, float(sp.get("duration_ms", 0.0))),
                str(sp.get("status", "ok"))[:16],
                str(sp.get("error_msg", ""))[:300],
                attrs_json,
            ))
        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO spans(span_id,trace_id,parent_span_id,node_id,service_id,name,kind,start_ts,duration_ms,status,error_msg,attributes_json) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            self._conn.commit()
        return len(rows)

    def get_trace_spans(self, trace_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spans WHERE trace_id=? ORDER BY start_ts ASC, rowid ASC",
                (trace_id,),
            ).fetchall()
        out: List[Dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            try:
                d["attributes"] = json.loads(d.pop("attributes_json", "{}") or "{}")
            except Exception:
                d["attributes"] = {}
            out.append(d)
        return out

    def list_traces(
        self,
        service_id: Optional[str] = None,
        status: Optional[str] = None,
        min_duration_ms: Optional[float] = None,
        since_ts: Optional[float] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        lim = max(1, min(200, int(limit)))
        where_clauses: List[str] = []
        params: List[Any] = []
        if since_ts is not None:
            where_clauses.append("start_ts >= ?")
            params.append(float(since_ts))
        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
        sql = f"""
        SELECT
            trace_id,
            MIN(start_ts) AS start_ts,
            MAX(duration_ms) AS max_span_ms,
            ROUND(MAX(start_ts + duration_ms / 1000.0) - MIN(start_ts), 6) * 1000.0 AS wall_ms,
            COUNT(*) AS span_count,
            SUM(CASE WHEN status='error' THEN 1 ELSE 0 END) AS error_count
        FROM spans
        {where_sql}
        GROUP BY trace_id
        ORDER BY start_ts DESC
        LIMIT 400
        """
        with self._lock:
            agg_rows = self._conn.execute(sql, params).fetchall()
            results: List[Dict[str, Any]] = []
            for r in agg_rows:
                tid = str(r["trace_id"])
                sp_rows = self._conn.execute(
                    "SELECT span_id, parent_span_id, node_id, service_id, name, duration_ms, status, error_msg "
                    "FROM spans WHERE trace_id=? ORDER BY start_ts ASC, rowid ASC",
                    (tid,),
                ).fetchall()
                if not sp_rows:
                    continue
                services = sorted({str(s["service_id"]) for s in sp_rows})
                if service_id and service_id not in services:
                    continue
                root = next((s for s in sp_rows if not s["parent_span_id"]), sp_rows[0])
                total_ms = round(max(float(r["max_span_ms"] or 0.0), float(r["wall_ms"] or 0.0)), 2)
                err_cnt = int(r["error_count"] or 0)
                tr_status = "error" if err_cnt > 0 else "ok"
                if status and status.lower() != "all" and tr_status != status.lower():
                    continue
                if min_duration_ms is not None and total_ms < float(min_duration_ms):
                    continue
                slowest = max(sp_rows, key=lambda s: float(s["duration_ms"]))
                err_span = next((s for s in sp_rows if str(s["status"]) == "error"), None)
                results.append({
                    "trace_id": tid,
                    "root_service": str(root["service_id"]),
                    "root_name": str(root["name"]),
                    "node_id": str(root["node_id"]),
                    "services": services,
                    "start_ts": float(r["start_ts"]),
                    "duration_ms": total_ms,
                    "span_count": int(r["span_count"]),
                    "error_count": err_cnt,
                    "status": tr_status,
                    "slowest_span": f"{slowest['service_id']}:{slowest['name']} ({float(slowest['duration_ms']):.1f}ms)",
                    "error_msg": str(err_span["error_msg"]) if err_span else "",
                })
                if len(results) >= lim:
                    break
        return results

    def query_anomalous_traces(
        self,
        service_id: str,
        since_ts: float,
        until_ts: float,
        slow_threshold_ms: float = 500.0,
        limit: int = 5,
    ) -> List[Dict[str, Any]]:
        """Return error or slow traces touching `service_id` in [since_ts, until_ts] for offline RCA."""
        traces = self.list_traces(service_id=service_id, since_ts=since_ts, limit=100)
        anomalous = [
            t for t in traces
            if t["start_ts"] <= until_ts and (t["status"] == "error" or t["duration_ms"] >= slow_threshold_ms)
        ]
        anomalous.sort(key=lambda t: (0 if t["status"] == "error" else 1, -t["duration_ms"]))
        return anomalous[: max(1, int(limit))]

    def prune_expired(self, now_ts: Optional[float] = None, retention_days: int = 7) -> Dict[str, int]:
        cutoff = (now_ts if now_ts is not None else time.time()) - retention_days * 86400
        with self._lock:
            cm = self._conn.execute("DELETE FROM metrics_raw WHERE ts < ?", (cutoff,))
            cr = self._conn.execute("DELETE FROM remediation_events WHERE ts < ?", (cutoff,))
            cs = self._conn.execute("DELETE FROM spans WHERE start_ts < ?", (cutoff,))
            self._conn.commit()
            return {"pruned_metrics": cm.rowcount, "pruned_remediations": cr.rowcount, "pruned_spans": cs.rowcount}
