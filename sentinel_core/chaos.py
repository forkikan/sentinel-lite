"""Automated chaos benchmarks: semantic HTTP 500 MTTR, topology suppression, log alert, breaker OPEN."""

from __future__ import annotations

from pathlib import Path
import platform
import resource
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List
import urllib.request

from sentinel_core.engine import Remediator, generate_rca_report
from sentinel_core.model import LogWatchConfig, NodeConfig, ProbeConfig, SentinelConfig, Storage
from sentinel_core.runtime import ControlPlane, SentinelAgent
from sentinel_core.tracing import Tracer, new_span_id, new_trace_id


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _current_rss_mb() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / (1024.0 * 1024.0) if platform.system() == "Darwin" else rss / 1024.0, 2)


def _http_ok(url: str) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=1.5) as r:
            return 200 <= r.getcode() < 400
    except Exception:
        return False


def bench_semantic_hang_mttr() -> Dict[str, Any]:
    """Scenario 1: HTTP 500 semantic hang on live mock_target -> Tier 1 auto-remediate & measure MTTR."""
    mock_script = Path(__file__).resolve().parent.parent / "demo" / "mock_target.py"
    t_port, cp_port = _free_port(), _free_port()
    with tempfile.TemporaryDirectory(prefix="sentinel_mttr_") as tmp:
        log_file, db_file = Path(tmp) / "mock.log", Path(tmp) / "sentinel.db"
        proc = subprocess.Popen(
            [sys.executable, str(mock_script), "--host", "127.0.0.1", "--port", str(t_port), "--log-file", str(log_file)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        cp = agent = None
        try:
            end = time.monotonic() + 5.0
            while time.monotonic() < end and not _http_ok(f"http://127.0.0.1:{t_port}/health"):
                time.sleep(0.05)

            recover_cmd = f"{sys.executable} -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:{t_port}/chaos?mode=ok', timeout=2)\""
            cfg = SentinelConfig(
                server_host="127.0.0.1", server_port=cp_port, db_path=str(db_file), agent_flush_interval_sec=1,
                nodes={"edge-nas": NodeConfig("edge-nas", "always_on", 30)},
                probes=[ProbeConfig("payment-api", "edge-nas", "http", f"http://127.0.0.1:{t_port}/health", interval_sec=0.2, slo_target=0.99, tier=1, restart_cmd=recover_cmd)],
                log_watches=[LogWatchConfig("w-pay", "edge-nas", "payment-api", str(log_file), max_size_mb=5.0, tail_lines=20)],
            )
            st = Storage(cfg.db_path)
            cp = ControlPlane(cfg, st, Remediator(cfg, st, max_failures=3, cooldown_sec=1.0, verify_probes=2, verify_interval_sec=0.1))
            httpd = cp.start_http(eval_interval_sec=0.25)
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            agent = SentinelAgent(cfg, "edge-nas", f"http://127.0.0.1:{cp_port}")
            agent.start_background(interval_sec=0.2)
            time.sleep(0.45)

            fault_ts = time.monotonic()
            with urllib.request.urlopen(f"http://127.0.0.1:{t_port}/chaos?mode=fail", timeout=2):
                pass

            recovered, wall_mttr = False, None
            wait_end = time.monotonic() + 10.0
            while time.monotonic() < wait_end:
                incs = cp.storage.list_incidents(5)
                if incs and incs[0]["status"] == "resolved":
                    wall_mttr, recovered = round(time.monotonic() - fault_ts, 3), True
                    break
                time.sleep(0.15)

            incs, rems = cp.storage.list_incidents(5), cp.storage.list_remediations(10)
            has_rca = bool(incs and "# Incident RCA: `payment-api`" in incs[0].get("rca_markdown", ""))
            return {
                "scenario": "1_semantic_http500_tier1_mttr",
                "passed": recovered and has_rca and any(r["outcome"] == "succeeded" for r in rems),
                "measured_mttr_sec": wall_mttr,
                "incident_mttr_sec": incs[0]["mttr_sec"] if incs else None,
                "remediation_count": sum(1 for r in rems if r["action"] == "restart_and_verify"),
                "rca_generated": has_rca,
            }
        finally:
            if agent:
                agent.stop()
            if cp:
                cp.stop_http()
                cp.storage.close()
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()


def bench_topology_suppression() -> Dict[str, Any]:
    """Scenario 2: Cross-node upstream failure -> cascade suppression noise reduction + ephemeral silence."""
    cfg = SentinelConfig(
        db_path=":memory:",
        nodes={"edge-nas": NodeConfig("edge-nas", "always_on", 45), "mac-ws": NodeConfig("mac-ws", "ephemeral_workstation", 45)},
        probes=[
            ProbeConfig("db-primary", "edge-nas", "tcp", "127.0.0.1:5432", tier=2),
            ProbeConfig("auth-svc", "edge-nas", "http", "http://127.0.0.1:8001/health", depends_on=["db-primary"]),
            ProbeConfig("api-gw", "edge-nas", "http", "http://127.0.0.1:8002/health", depends_on=["auth-svc"]),
            ProbeConfig("order-svc", "edge-nas", "http", "http://127.0.0.1:8003/health", depends_on=["db-primary"]),
            ProbeConfig("billing-svc", "edge-nas", "http", "http://127.0.0.1:8004/health", depends_on=["api-gw"]),
            ProbeConfig("dev-preview", "mac-ws", "http", "http://127.0.0.1:9000/health", tier=2),
        ],
    )
    cp = ControlPlane(cfg, Storage(":memory:"))
    try:
        base = 1700000000.0
        cp.storage.upsert_node("edge-nas", "always_on", base + 20, "online")
        cp.storage.upsert_node("mac-ws", "ephemeral_workstation", base - 120, "online")
        failing = ["db-primary", "auth-svc", "api-gw", "order-svc", "billing-svc"]
        for i in range(2):
            ts = base + i * 10
            cp.storage.insert_metrics([{"ts": ts, "node_id": "edge-nas", "service_id": s, "metric": "probe_up", "value": 0.0} for s in failing])
            cp.run_evaluation_cycle(now_ts=ts)
        evals = {e.service_id: e for e in cp.last_evaluations}
        firing = [e.service_id for e in cp.last_evaluations if e.status == "firing"]
        suppressed = [e.service_id for e in cp.last_evaluations if e.status == "suppressed"]
        eph_ok = evals["dev-preview"].status == "ephemeral_offline"
        root_ok = all(evals[s].suppressed_by == "db-primary" for s in suppressed)
        return {
            "scenario": "2_topology_cascade_suppression",
            "passed": firing == ["db-primary"] and len(suppressed) == 4 and eph_ok and root_ok,
            "total_failed_services": len(failing),
            "firing_alerts": len(firing),
            "suppressed_alerts": len(suppressed),
            "noise_reduction_pct": round((len(suppressed) / len(failing)) * 100.0, 1),
            "ephemeral_workstation_silent": eph_ok,
        }
    finally:
        cp.storage.close()


def bench_log_threshold_alert() -> Dict[str, Any]:
    """Scenario 3: Log bloat & tail error keywords -> Tier 0 read-only alert (no rotation tampering)."""
    with tempfile.TemporaryDirectory(prefix="sentinel_log_") as tmp:
        lp = Path(tmp) / "app.log"
        lp.write_text(("2026-12-14 19:50:00 INFO ok " + "x" * 200 + "\n") * 2600 + "2026-12-14 19:51:00 ERROR db pool exhausted\n", encoding="utf-8")
        orig_sz = lp.stat().st_size
        cfg = SentinelConfig(db_path=":memory:", nodes={"edge-nas": NodeConfig("edge-nas")}, log_watches=[LogWatchConfig("w-app", "edge-nas", "app-svc", str(lp), max_size_mb=0.5, tail_lines=30)])
        cp = ControlPlane(cfg, Storage(":memory:"))
        try:
            ag, now = SentinelAgent(cfg, "edge-nas"), time.time()
            ag.collect_once(now_ts=now)
            cp.ingest({"node_id": "edge-nas", "role": "always_on", "ts": now, "metrics": ag.metric_buffer.drain(100)})
            out = cp.run_evaluation_cycle(now_ts=now)
            alerts = [a for a in cp.storage.list_alerts(active_only=True) if a["rule"] == "log_watch_threshold"]
            untouched = lp.stat().st_size == orig_sz and not Path(f"{lp}.1").exists()
            return {
                "scenario": "3_log_size_and_tail_tier0_alert",
                "passed": bool(alerts) and untouched and any(r["action"] == "log_threshold_alert" for r in out["remediations"]),
                "log_size_mb": round(orig_sz / (1024.0 * 1024.0), 3),
                "alert_message": alerts[0]["message"] if alerts else "",
                "file_untouched_readonly": untouched,
            }
        finally:
            cp.storage.close()


def bench_circuit_breaker_open() -> Dict[str, Any]:
    """Scenario 4: Consecutive remediation failures -> Circuit breaker OPEN stops restart storm."""
    cfg = SentinelConfig(db_path=":memory:", nodes={"edge-nas": NodeConfig("edge-nas")}, probes=[ProbeConfig("broken-svc", "edge-nas", "http", "http://127.0.0.1:19999/health", tier=1, restart_cmd="exit 1")])
    st = Storage(":memory:")
    rem = Remediator(cfg, st, max_failures=3, cooldown_sec=5.0, verify_probes=1, verify_interval_sec=0.0, probe_runner=lambda _p: False, cmd_runner=lambda _c, _w: 1)
    cp = ControlPlane(cfg, st, rem)
    try:
        base, blocked = 1700001000.0, 0
        cp.storage.upsert_node("edge-nas", "always_on", base + 100, "online")
        for step in range(7):
            ts = base + step * 10.0
            cp.storage.insert_metrics([{"ts": ts, "node_id": "edge-nas", "service_id": "broken-svc", "metric": "probe_up", "value": 0.0}])
            blocked += sum(1 for r in cp.run_evaluation_cycle(now_ts=ts)["remediations"] if r["action"] == "circuit_breaker_block")
        b = rem.get_breaker("broken-svc")
        return {
            "scenario": "4_circuit_breaker_open_storm_guard",
            "passed": b.state == "OPEN" and b.total_attempts == 3 and blocked >= 3,
            "breaker_state": b.state,
            "total_restart_attempts": b.total_attempts,
            "blocked_storm_cycles": blocked,
        }
    finally:
        st.close()


def bench_anomaly_first_tracing() -> Dict[str, Any]:
    """Scenario 5: Anomaly-First Sampling under burst load -> 100% error/slow retained, bounded buffer, RCA attached."""
    cfg = SentinelConfig(
        db_path=":memory:",
        nodes={"edge-nas": NodeConfig("edge-nas")},
        probes=[ProbeConfig("batch-worker", "edge-nas", "http", "http://127.0.0.1:18080/health", tier=2)],
        trace_slow_threshold_ms=500.0,
        trace_normal_sample_rate=0.05,
        trace_max_spans_per_ingest=500,
    )
    st = Storage(":memory:")
    cp = ControlPlane(cfg, st)
    try:
        now = time.time()
        tracer = Tracer(
            service_id="batch-worker",
            node_id="edge-nas",
            slow_threshold_ms=500.0,
            normal_sample_rate=0.05,
            max_buffer_size=40,
        )
        # 200 fast normal spans
        for i in range(200):
            tracer.record_span({
                "span_id": new_span_id(),
                "trace_id": new_trace_id(),
                "parent_span_id": "",
                "node_id": "edge-nas",
                "service_id": "batch-worker",
                "name": f"fast_tick_{i}",
                "kind": "job",
                "start_ts": now - 10 + i * 0.01,
                "duration_ms": 12.0,
                "status": "ok",
                "error_msg": "",
                "attributes": {},
            })
        # 10 slow spans + 5 error spans
        slow_ids: List[str] = []
        for i in range(10):
            tid = new_trace_id()
            slow_ids.append(tid)
            tracer.record_span({
                "span_id": new_span_id(),
                "trace_id": tid,
                "parent_span_id": "",
                "node_id": "edge-nas",
                "service_id": "batch-worker",
                "name": f"fetch_data_slow_{i}",
                "kind": "job",
                "start_ts": now - 5 + i * 0.1,
                "duration_ms": 820.0,
                "status": "ok",
                "error_msg": "",
                "attributes": {"phase": "data_fetch"},
            })
        err_ids: List[str] = []
        for i in range(5):
            tid = new_trace_id()
            err_ids.append(tid)
            tracer.record_span({
                "span_id": new_span_id(),
                "trace_id": tid,
                "parent_span_id": "",
                "node_id": "edge-nas",
                "service_id": "batch-worker",
                "name": f"db_write_err_{i}",
                "kind": "job",
                "start_ts": now - 2 + i * 0.1,
                "duration_ms": 45.0,
                "status": "error",
                "error_msg": "sqlite3.OperationalError: database is locked",
                "attributes": {"phase": "db_write"},
            })

        buffered = tracer.drain(200)
        cp.ingest_traces({"spans": buffered, "pre_sampled": True})
        stored_traces = {t["trace_id"]: t for t in st.list_traces(service_id="batch-worker", limit=200)}
        slow_kept = sum(1 for tid in slow_ids if tid in stored_traces)
        err_kept = sum(1 for tid in err_ids if tid in stored_traces)
        normal_kept = len(stored_traces) - slow_kept - err_kept
        rca_md = generate_rca_report(cfg, st, "batch-worker", incident_ts=now, use_llm=False)
        rca_attached = "## Slow & Error Traces" in rca_md and err_ids[0] in rca_md
        passed = (
            slow_kept == 10
            and err_kept == 5
            and normal_kept <= 30
            and len(buffered) <= 40
            and rca_attached
        )
        return {
            "scenario": "5_anomaly_first_tracing_sampling_and_rca",
            "passed": passed,
            "slow_retained": f"{slow_kept}/10",
            "error_retained": f"{err_kept}/5",
            "normal_retained_out_of_200": normal_kept,
            "tracer_sampled_out": tracer.sampled_out_count,
            "tracer_dropped": tracer.dropped_count,
            "rca_trace_attached": rca_attached,
        }
    finally:
        st.close()


def run_all_benchmarks() -> Dict[str, Any]:
    results: List[Dict[str, Any]] = [
        bench_semantic_hang_mttr(),
        bench_topology_suppression(),
        bench_log_threshold_alert(),
        bench_circuit_breaker_open(),
        bench_anomaly_first_tracing(),
    ]
    rss_mb = _current_rss_mb()
    return {"all_passed": all(r["passed"] for r in results), "process_rss_mb": rss_mb, "rss_under_40mb": rss_mb < 40.0, "benchmarks": results}
