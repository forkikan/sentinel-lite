"""Resilience, concurrency, malformed-input, and webhook-format unit tests for sentinel-lite."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

from sentinel_core.chaos import _free_port
from sentinel_core.engine import Remediator, SLOEngine
from sentinel_core.model import LogWatchConfig, NodeConfig, ProbeConfig, SentinelConfig, Storage
from sentinel_core.runtime import (
    ControlPlane,
    SentinelAgent,
    build_webhook_payload,
    check_log_watch,
)


class TestResilienceAndConcurrency(unittest.TestCase):
    def test_concurrent_sqlite_wal_read_write(self) -> None:
        """4 writer threads + 2 reader threads hammer SQLite WAL without OperationalError."""
        with tempfile.TemporaryDirectory() as tmp:
            st = Storage(Path(tmp) / "wal_stress.db")
            errors = []
            stop = threading.Event()
            base_ts = 1700000000.0

            def _writer(tid: int) -> None:
                try:
                    for i in range(40):
                        st.insert_metrics([
                            {
                                "ts": base_ts + tid * 100 + i,
                                "node_id": f"n{tid}",
                                "service_id": f"svc-{tid}",
                                "metric": "probe_up",
                                "value": 1.0,
                            }
                        ])
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            def _reader() -> None:
                try:
                    while not stop.is_set():
                        st.latest_metrics()
                        st.list_nodes()
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            writers = [threading.Thread(target=_writer, args=(i,)) for i in range(4)]
            readers = [threading.Thread(target=_reader) for _ in range(2)]
            try:
                for t in readers + writers:
                    t.start()
                for t in writers:
                    t.join(timeout=10)
                stop.set()
                for t in readers:
                    t.join(timeout=5)
                self.assertEqual(errors, [], f"Concurrent SQLite errors: {errors}")
                total = sum(len(st.query_metrics(f"svc-{i}", "probe_up", 0, base_ts + 1000)) for i in range(4))
                self.assertEqual(total, 160)
            finally:
                st.close()

    def test_agent_disconnect_requeue_and_reconnect(self) -> None:
        """Agent requeues into bounded RingBuffer while offline and flushes once server returns."""
        port = _free_port()
        cfg = SentinelConfig(
            server_host="127.0.0.1",
            server_port=port,
            db_path=":memory:",
            agent_buffer_capacity=16,
            nodes={"edge-1": NodeConfig("edge-1", "always_on", 60)},
        )
        agent = SentinelAgent(cfg, node_id="edge-1", server_url=f"http://127.0.0.1:{port}")
        agent.metric_buffer.push_many([
            {"ts": 1700000000.0 + i, "node_id": "edge-1", "service_id": "svc", "metric": "probe_up", "value": 1.0}
            for i in range(5)
        ])
        # Server is down -> flush fails and requeues all 5 items
        self.assertFalse(agent.flush_once())
        self.assertEqual(len(agent.metric_buffer), 5)

        # Bring ControlPlane online -> flush succeeds and delivers metrics
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            self.assertTrue(agent.flush_once())
            self.assertEqual(len(agent.metric_buffer), 0)
            rows = cp.storage.query_metrics("svc", "probe_up", 0, 1800000000.0)
            self.assertEqual(len(rows), 5)
        finally:
            cp.stop_http()
            cp.storage.close()

    def test_http_ui_health_and_malformed_requests(self) -> None:
        """Verify GET / returns HTML, /health returns JSON, malformed POST returns 400, unknown path 404."""
        port = _free_port()
        cfg = SentinelConfig(server_host="127.0.0.1", server_port=port, db_path=":memory:")
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as r:
                self.assertEqual(r.getcode(), 200)
                self.assertIn("text/html", r.headers.get("Content-Type", ""))
                html = r.read().decode("utf-8")
                self.assertIn("Sentinel-Lite SRE Control Plane", html)

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as r:
                self.assertEqual(json.loads(r.read().decode("utf-8"))["status"], "ok")

            # Invalid JSON -> 400
            bad_json = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/ingest",
                data=b"{not-valid-json",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_json, timeout=2)
            self.assertEqual(ctx.exception.code, 400)

            # Missing node_id -> 400
            no_node = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/ingest",
                data=json.dumps({"metrics": []}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx2:
                urllib.request.urlopen(no_node, timeout=2)
            self.assertEqual(ctx2.exception.code, 400)

            # Unknown path -> 404
            with self.assertRaises(urllib.error.HTTPError) as ctx3:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/does-not-exist", timeout=2)
            self.assertEqual(ctx3.exception.code, 404)
        finally:
            cp.stop_http()
            cp.storage.close()

    def test_ephemeral_workstation_silence_vs_always_on_suppression(self) -> None:
        """Offline ephemeral workstation stays silent; offline always_on node suppresses children."""
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={
                "mac-dev": NodeConfig("mac-dev", "ephemeral_workstation", 30),
                "nas-prod": NodeConfig("nas-prod", "always_on", 30),
            },
            probes=[
                ProbeConfig("local-app", "mac-dev", "http", "http://127.0.0.1:1/h"),
                ProbeConfig("nas-api", "nas-prod", "http", "http://127.0.0.1:2/h"),
            ],
        )
        st = Storage(":memory:")
        slo = SLOEngine(cfg, st)
        try:
            t0 = 1700000000.0
            st.upsert_node("mac-dev", "ephemeral_workstation", t0, "online")
            st.upsert_node("nas-prod", "always_on", t0, "online")
            evals = {e.service_id: e for e in slo.evaluate_all(t0 + 120)}
            self.assertEqual(evals["local-app"].status, "ephemeral_offline")
            self.assertEqual(evals["nas-api"].status, "suppressed")
            self.assertEqual(evals["nas-api"].suppressed_by, "node:nas-prod:down")
        finally:
            st.close()

    def test_log_watch_edge_cases_and_readonly_invariance(self) -> None:
        """Missing file, empty file, and non-UTF8 bytes never crash or alter file metadata."""
        with tempfile.TemporaryDirectory() as tmp:
            missing = LogWatchConfig("w0", "n1", "s", str(Path(tmp) / "missing.log"))
            self.assertEqual(check_log_watch(missing), [])

            empty_p = Path(tmp) / "empty.log"
            empty_p.write_bytes(b"")
            out_empty = {m["metric"]: m["value"] for m in check_log_watch(LogWatchConfig("w1", "n1", "s", str(empty_p)))}
            self.assertEqual(out_empty["log_size_mb"], 0.0)
            self.assertEqual(out_empty["log_tail_errors"], 0.0)

            bin_p = Path(tmp) / "binary.log"
            raw = b"\xff\xfeINFO ok\n\x80ERROR bad utf8\n"
            bin_p.write_bytes(raw)
            st_before = bin_p.stat()
            out_bin = {m["metric"]: m["value"] for m in check_log_watch(LogWatchConfig("w2", "n1", "s", str(bin_p)))}
            st_after = bin_p.stat()
            self.assertEqual(out_bin["log_tail_errors"], 1.0)
            self.assertEqual(st_before.st_size, st_after.st_size)
            self.assertEqual(st_before.st_mtime_ns, st_after.st_mtime_ns)

    def test_tier2_never_runs_restart_cmd_and_webhook_payload_formatting(self) -> None:
        """Tier 2 advisory probes never invoke cmd_runner; webhook formats Feishu vs generic."""
        called = []
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"n1": NodeConfig("n1")},
            probes=[ProbeConfig("db-core", "n1", "http", "http://127.0.0.1:1/h", tier=2, restart_cmd="rm -rf /never")],
        )
        st = Storage(":memory:")
        rem = Remediator(cfg, st, cmd_runner=lambda cmd, cwd: called.append(cmd) or 0)
        try:
            res = rem.remediate_service(cfg.probes[0], 100.0)
            self.assertEqual(res["outcome"], "awaiting_human")
            self.assertEqual(called, [])
        finally:
            st.close()

        feishu = build_webhook_payload("https://open.feishu.cn/open-apis/bot/v2/hook/abc", "hello")
        self.assertEqual(feishu, {"msg_type": "text", "content": {"text": "hello"}})
        lark = build_webhook_payload("https://open.larksuite.com/open-apis/bot/v2/hook/abc", "hi")
        self.assertEqual(lark, {"msg_type": "text", "content": {"text": "hi"}})
        generic = build_webhook_payload("https://hooks.slack.com/services/T00/B00/XXX", "alert")
        self.assertEqual(generic, {"text": "alert"})


if __name__ == "__main__":
    unittest.main()
