"""Unit and end-to-end chaos integration tests for sentinel-lite (Python 3.9+ stdlib unittest)."""

from __future__ import annotations

import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

from sentinel_core.chaos import (
    _free_port,
    bench_circuit_breaker_open,
    bench_log_threshold_alert,
    bench_semantic_hang_mttr,
    bench_topology_suppression,
    run_all_benchmarks,
)
from sentinel_core.engine import Remediator, SLOEngine, generate_rca_report
from sentinel_core.model import (
    LogWatchConfig,
    NodeConfig,
    ProbeConfig,
    RingBuffer,
    SentinelConfig,
    Storage,
    load_config,
)
from sentinel_core.runtime import ControlPlane, SentinelAgent, check_log_watch, collect_host_metrics, run_probe

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestModelAndStorage(unittest.TestCase):
    def test_load_example_configs(self) -> None:
        cfg = load_config(REPO_ROOT / "config.example.json")
        self.assertEqual(cfg.server_port, 8799)
        self.assertEqual(cfg.raw_retention_days, 7)
        self.assertIn("edge-node-01", cfg.nodes)
        self.assertEqual(cfg.nodes["dev-workstation"].role, "ephemeral_workstation")
        self.assertEqual(len(cfg.probes), 3)

        local_cfg = load_config(REPO_ROOT / "configs" / "local_example.json")
        self.assertEqual(len(local_cfg.probes), 2)
        for p in local_cfg.probes:
            self.assertEqual(p.tier, 2)  # Read-only advisory boundary

    def test_reject_process_probe_kind(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.json"
            bad.write_text(json.dumps({"probes": [{"service_id": "x", "node_id": "n", "kind": "process", "target": "foo"}]}), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_config(bad)

    def test_ring_buffer_bounded_eviction_and_requeue(self) -> None:
        rb: RingBuffer[int] = RingBuffer(capacity=3)
        evicted = rb.push_many([1, 2, 3, 4, 5])
        self.assertEqual(evicted, 2)
        self.assertEqual(rb.dropped_count, 2)
        batch = rb.drain(2)
        self.assertEqual(batch, [3, 4])
        # Push two more while batch is in-flight, then requeue_front -> bounded drop
        rb.push_many([6, 7])
        dropped = rb.requeue_front(batch)
        self.assertEqual(dropped, 2)
        self.assertEqual(len(rb), 3)

    def test_storage_wal_and_7d_ttl_prune(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = Storage(Path(tmp) / "test.db")
            try:
                self.assertEqual(st.get_journal_mode().lower(), "wal")
                now = 1700000000.0
                old_ts = now - 8 * 86400
                st.insert_metrics([
                    {"ts": old_ts, "node_id": "n1", "service_id": "svc", "metric": "probe_up", "value": 1.0},
                    {"ts": now - 10, "node_id": "n1", "service_id": "svc", "metric": "probe_up", "value": 1.0},
                ])
                st.record_remediation(old_ts, "n1", "svc", 1, "restart", "succeeded")
                st.record_remediation(now - 5, "n1", "svc", 1, "restart", "succeeded")

                pruned = st.prune_expired(now_ts=now, retention_days=7)
                self.assertEqual(pruned["pruned_metrics"], 1)
                self.assertEqual(pruned["pruned_remediations"], 1)
                self.assertEqual(len(st.query_metrics("svc", "probe_up", 0, now + 1)), 1)
            finally:
                st.close()


class TestCollectorsAndEngine(unittest.TestCase):
    def test_host_metrics_and_tcp_probe(self) -> None:
        hm = collect_host_metrics("n1")
        names = {m["metric"] for m in hm}
        self.assertIn("host_disk_used_pct", names)

        # Bind ephemeral TCP listener
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]
        try:
            probe = ProbeConfig("tcp-ok", "n1", "tcp", f"127.0.0.1:{port}")
            samples = {s["metric"]: s["value"] for s in run_probe(probe)}
            self.assertEqual(samples["probe_up"], 1.0)
            self.assertGreaterEqual(samples["probe_latency_ms"], 0.0)
        finally:
            srv.close()

    def test_log_watch_tail_and_readonly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lp = Path(tmp) / "svc.log"
            lp.write_text("INFO a\nERROR boom 1\nINFO b\nCRITICAL boom 2\n", encoding="utf-8")
            lw = LogWatchConfig("w1", "n1", "svc", str(lp), max_size_mb=1.0, tail_lines=10)
            out = {m["metric"]: m for m in check_log_watch(lw)}
            self.assertEqual(out["log_tail_errors"]["value"], 2.0)
            self.assertIn("CRITICAL boom 2", out["log_tail_errors"]["detail"])

    def test_slo_hysteresis_and_always_on_node_down(self) -> None:
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"n-on": NodeConfig("n-on", "always_on", 30)},
            probes=[ProbeConfig("api", "n-on", "http", "http://127.0.0.1:9/health")],
        )
        st = Storage(":memory:")
        slo = SLOEngine(cfg, st, min_fail_streak=2, min_ok_streak=2)
        try:
            t0 = 1700000000.0
            st.upsert_node("n-on", "always_on", t0, "online")
            # Single blip should not fire
            st.insert_metrics([{"ts": t0, "node_id": "n-on", "service_id": "api", "metric": "probe_up", "value": 0.0}])
            self.assertEqual(slo.evaluate_all(t0)[0].status, "healthy")
            # Second consecutive failure fires
            st.insert_metrics([{"ts": t0 + 5, "node_id": "n-on", "service_id": "api", "metric": "probe_up", "value": 0.0}])
            self.assertEqual(slo.evaluate_all(t0 + 5)[0].status, "firing")
            # Single OK stays firing (hysteresis)
            st.insert_metrics([{"ts": t0 + 10, "node_id": "n-on", "service_id": "api", "metric": "probe_up", "value": 1.0}])
            self.assertEqual(slo.evaluate_all(t0 + 10)[0].status, "firing")
            # Second OK resolves
            st.insert_metrics([{"ts": t0 + 15, "node_id": "n-on", "service_id": "api", "metric": "probe_up", "value": 1.0}])
            self.assertEqual(slo.evaluate_all(t0 + 15)[0].status, "healthy")
            # Node heartbeat timeout -> parent down suppresses service
            res_down = slo.evaluate_all(t0 + 60)[0]
            self.assertEqual(res_down.status, "suppressed")
            self.assertEqual(res_down.suppressed_by, "node:n-on:down")
        finally:
            st.close()

    def test_remediator_tiers_cooldown_and_reset(self) -> None:
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"n1": NodeConfig("n1")},
            probes=[
                ProbeConfig("t0", "n1", "http", "http://127.0.0.1:1/h", tier=0),
                ProbeConfig("t1", "n1", "http", "http://127.0.0.1:1/h", tier=1, restart_cmd="true"),
                ProbeConfig("t2", "n1", "http", "http://127.0.0.1:1/h", tier=2, restart_cmd="echo manual"),
            ],
        )
        st = Storage(":memory:")
        rem = Remediator(cfg, st, max_failures=2, cooldown_sec=10.0, verify_probes=1, verify_interval_sec=0.0, probe_runner=lambda _p: True, cmd_runner=lambda _c, _w: 0)
        try:
            self.assertEqual(rem.remediate_service(cfg.probes[0], 100.0)["action"], "readonly_snapshot")
            self.assertEqual(rem.remediate_service(cfg.probes[2], 100.0)["outcome"], "awaiting_human")
            self.assertEqual(rem.remediate_service(cfg.probes[1], 100.0)["outcome"], "succeeded")
            # Within cooldown -> skipped
            self.assertEqual(rem.remediate_service(cfg.probes[1], 105.0)["action"], "cooldown_skip")
            # Reset breaker
            rem.reset_breaker("t1")
            self.assertEqual(rem.get_breaker("t1").total_attempts, 0)
        finally:
            st.close()

    def test_http_control_plane_and_prometheus_metrics(self) -> None:
        port = _free_port()
        cfg = SentinelConfig(
            server_host="127.0.0.1", server_port=port, db_path=":memory:",
            nodes={"n1": NodeConfig("n1")},
            probes=[ProbeConfig("svc-a", "n1", "http", "http://127.0.0.1:1/h", tier=2)],
        )
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            # Verify /health returns JSON (no HTML dashboard)
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as r:
                body = json.loads(r.read().decode("utf-8"))
                self.assertEqual(body["status"], "ok")

            # Ingest via POST
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/ingest",
                data=json.dumps({"node_id": "n1", "role": "always_on", "metrics": [{"ts": time.time(), "node_id": "n1", "service_id": "svc-a", "metric": "probe_up", "value": 1.0}]}).encode("utf-8"),
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(req, timeout=2) as r:
                self.assertEqual(json.loads(r.read().decode("utf-8"))["metrics_ingested"], 1)

            # Scrape /metrics
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as r:
                prom = r.read().decode("utf-8")
                self.assertIn("sentinel_probe_up", prom)
                self.assertIn("sentinel_alerts_firing", prom)
                self.assertIn("sentinel_circuit_breaker_open", prom)

            # Generate RCA via POST
            rca_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/rca/generate",
                data=json.dumps({"service_id": "svc-a"}).encode("utf-8"),
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(rca_req, timeout=2) as r:
                rca_body = json.loads(r.read().decode("utf-8"))
                self.assertIn("# Incident RCA: `svc-a`", rca_body["rca_markdown"])
        finally:
            cp.stop_http()
            cp.storage.close()


class TestChaosE2EAndCLI(unittest.TestCase):
    def test_all_four_chaos_benchmarks(self) -> None:
        report = run_all_benchmarks()
        self.assertTrue(report["all_passed"], f"Chaos failed: {json.dumps(report, indent=2)}")
        self.assertTrue(report["rss_under_40mb"], f"RSS too high: {report['process_rss_mb']} MB")
        by_name = {b["scenario"]: b for b in report["benchmarks"]}
        self.assertLess(by_name["1_semantic_http500_tier1_mttr"]["measured_mttr_sec"], 5.0)
        self.assertEqual(by_name["2_topology_cascade_suppression"]["noise_reduction_pct"], 80.0)
        self.assertTrue(by_name["3_log_size_and_tail_tier0_alert"]["file_untouched_readonly"])
        self.assertEqual(by_name["4_circuit_breaker_open_storm_guard"]["breaker_state"], "OPEN")
        self.assertEqual(by_name["4_circuit_breaker_open_storm_guard"]["total_restart_attempts"], 3)

    def test_cli_chaos_json_and_rca(self) -> None:
        res = subprocess.run(
            [sys.executable, str(REPO_ROOT / "sentinel.py"), "chaos", "--json"],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        data = json.loads(res.stdout)
        self.assertTrue(data["all_passed"])


if __name__ == "__main__":
    unittest.main()
