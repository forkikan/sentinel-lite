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
import urllib.parse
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


    def test_query_series_sqlite_downsampling_and_max_points(self) -> None:
        """SQLite GROUP BY downsampling averages buckets and caps each series to latest max_points."""
        st = Storage(":memory:")
        try:
            st.insert_metrics([
                {"ts": 1000.0, "node_id": "n1", "service_id": "host", "metric": "host_mem_used_pct", "value": 10.0},
                {"ts": 1002.0, "node_id": "n1", "service_id": "host", "metric": "host_mem_used_pct", "value": 20.0},
                {"ts": 1015.0, "node_id": "n1", "service_id": "host", "metric": "host_mem_used_pct", "value": 30.0},
                {"ts": 1005.0, "node_id": "n1", "service_id": "svc1", "metric": "probe_latency_ms", "value": 5.0},
                {"ts": 1005.0, "node_id": "n1", "service_id": "svc1", "metric": "ignored_metric", "value": 99.0},
            ])
            rows = st.query_series(["host_mem_used_pct", "probe_latency_ms"], since_ts=0.0, bucket_sec=10)
            self.assertEqual(len(rows), 3)
            mem = [r for r in rows if r["metric"] == "host_mem_used_pct"]
            self.assertEqual([r["bucket_ts"] for r in mem], [1000, 1010])
            self.assertAlmostEqual(mem[0]["value"], 15.0, places=6)
            self.assertAlmostEqual(mem[1]["value"], 30.0, places=6)
            self.assertEqual(mem[0]["node_id"], "n1")
            self.assertEqual(mem[0]["service_id"], "host")
            self.assertFalse(any(r["metric"] == "ignored_metric" for r in rows))

            # 150 buckets -> max_points caps to the latest 5 buckets in ascending order.
            st.insert_metrics([
                {"ts": 2100.0 + i * 30.0, "node_id": "n2", "service_id": "host", "metric": "host_load1", "value": float(i)}
                for i in range(150)
            ])
            capped = st.query_series(["host_load1"], since_ts=0.0, bucket_sec=30, max_points=5)
            self.assertEqual(len(capped), 5)
            self.assertEqual([r["bucket_ts"] for r in capped], [2100 + i * 30 for i in range(145, 150)])
            self.assertEqual([round(r["value"]) for r in capped], [145, 146, 147, 148, 149])
            self.assertEqual(st.query_series(["host_load1"], 0.0, 30, max_points=0), [])
        finally:
            st.close()

    def test_metrics_series_windows_fallback_and_empty_db(self) -> None:
        """get_metrics_series returns downsampled series for 1h/6h/24h, falls back on invalid window, handles empty DB."""
        cp = ControlPlane(SentinelConfig(db_path=":memory:"), Storage(":memory:"))
        try:
            now = 1700000000.0
            empty = cp.get_metrics_series("1h", now_ts=now)
            self.assertEqual(empty["window"], "1h")
            self.assertEqual(empty["host"], [])
            self.assertEqual(empty["latency_ms"], [])
            self.assertEqual(empty["availability_pct"], [])
            self.assertEqual(empty["since_ts"], now - 3600)

            cp.storage.insert_metrics([
                {"ts": now - 120.0, "node_id": "n1", "service_id": "host", "metric": "host_mem_used_pct", "value": 42.5},
                {"ts": now - 90.0, "node_id": "n1", "service_id": "host", "metric": "host_load1", "value": 1.235},
                {"ts": now - 60.0, "node_id": "n1", "service_id": "api", "metric": "probe_latency_ms", "value": 12.345},
                {"ts": now - 55.0, "node_id": "n1", "service_id": "api", "metric": "probe_up", "value": 1.0},
                {"ts": now - 50.0, "node_id": "n1", "service_id": "api", "metric": "probe_up", "value": 0.0},
            ])
            d1 = cp.get_metrics_series("1h", now_ts=now)
            self.assertEqual((d1["window"], d1["bucket_sec"], d1["now_ts"]), ("1h", 30, now))
            host = {s["series_id"]: s for s in d1["host"]}
            self.assertIn("n1:host_mem_used_pct", host)
            self.assertEqual(host["n1:host_mem_used_pct"]["metric"], "host_mem_used_pct")
            self.assertIn("n1:host_load1", host)
            self.assertEqual(len(host["n1:host_mem_used_pct"]["points"]), 1)
            self.assertEqual(host["n1:host_mem_used_pct"]["points"][0][1], 42.5)
            lat = {s["series_id"]: s for s in d1["latency_ms"]}
            self.assertIn("api@n1", lat)
            self.assertEqual(lat["api@n1"]["points"][0][1], 12.35)
            avail = {s["series_id"]: s for s in d1["availability_pct"]}
            self.assertIn("api@n1", avail)
            for _, pct in avail["api@n1"]["points"]:
                self.assertIn(pct, (0.0, 100.0))

            d6 = cp.get_metrics_series("6h", now_ts=now)
            self.assertEqual((d6["window"], d6["bucket_sec"]), ("6h", 180))
            self.assertEqual(d6["since_ts"], now - 21600)
            d24 = cp.get_metrics_series("24h", now_ts=now)
            self.assertEqual((d24["window"], d24["bucket_sec"]), ("24h", 720))
            self.assertEqual(d24["since_ts"], now - 86400)
            dfb = cp.get_metrics_series("99d", now_ts=now)
            self.assertEqual((dfb["window"], dfb["bucket_sec"]), ("1h", 30))
        finally:
            cp.storage.close()

    def test_metrics_series_http_endpoint(self) -> None:
        """GET /api/metrics/series exposes 1h/6h/24h windows and invalid fallback; GET / has SVG trends."""
        port = _free_port()
        cfg = SentinelConfig(server_host="127.0.0.1", server_port=port, db_path=":memory:")
        cp = ControlPlane(cfg, Storage(":memory:"))
        now = time.time()
        cp.storage.insert_metrics([
            {"ts": now - 30.0, "node_id": "n1", "service_id": "host", "metric": "host_mem_used_pct", "value": 55.5},
            {"ts": now - 30.0, "node_id": "n1", "service_id": "api", "metric": "probe_latency_ms", "value": 8.0},
            {"ts": now - 30.0, "node_id": "n1", "service_id": "api", "metric": "probe_up", "value": 1.0},
        ])
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            for win, bucket in (("1h", 30), ("6h", 180), ("24h", 720)):
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/metrics/series?window={win}", timeout=2) as r:
                    self.assertEqual(r.getcode(), 200)
                    data = json.loads(r.read().decode("utf-8"))
                self.assertEqual(data["window"], win)
                self.assertEqual(data["bucket_sec"], bucket)
                self.assertTrue(data["host"])
                self.assertTrue(data["latency_ms"])
                self.assertTrue(data["availability_pct"])

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/metrics/series?window=bogus", timeout=2) as r:
                data = json.loads(r.read().decode("utf-8"))
            self.assertEqual((data["window"], data["bucket_sec"]), ("1h", 30))

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as r:
                html = r.read().decode("utf-8")
            self.assertIn("Trends (Zero-Dep SVG)", html)
            self.assertIn("/api/metrics/series", html)
            self.assertIn("polyline", html)
            self.assertIn("chart-host", html)
            self.assertIn("chart-latency", html)
            self.assertIn("chart-avail", html)
            self.assertNotIn("<script src", html)
        finally:
            cp.stop_http()
            cp.storage.close()


    def test_logs_tail_endpoint_filters_limit_and_hides_path(self) -> None:
        """Whitelisted /api/logs/tail filters by level/q/limit and never leaks file paths."""
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "svc.log"
            log_path.write_text(
                "\n".join([
                    "2026-01-01 INFO boot ok",
                    "2026-01-01 ERROR db timeout alpha",
                    "2026-01-01 WARN slow query",
                    "2026-01-01 ERROR disk full beta",
                    "2026-01-01 CRITICAL crash gamma",
                    "2026-01-01 ERROR db timeout delta",
                ]) + "\n",
                encoding="utf-8",
            )
            port = _free_port()
            cfg = SentinelConfig(
                server_host="127.0.0.1",
                server_port=port,
                db_path=":memory:",
                log_watches=[LogWatchConfig("svc-log", "n1", "svc", str(log_path))],
            )
            cp = ControlPlane(cfg, Storage(":memory:"))
            httpd = cp.start_http(eval_interval_sec=60.0)
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            try:
                url = f"http://127.0.0.1:{port}/api/logs/tail?watch_id=svc-log&level=ERROR&q=db&limit=1"
                with urllib.request.urlopen(url, timeout=2) as r:
                    self.assertEqual(r.getcode(), 200)
                    raw = r.read().decode("utf-8")
                    data = json.loads(raw)
                self.assertEqual(data["watch_id"], "svc-log")
                self.assertTrue(data["exists"])
                self.assertFalse(data["truncated"])
                self.assertEqual(data["matched_count"], 2)
                self.assertEqual(len(data["lines"]), 1)
                self.assertIn("delta", data["lines"][0])
                self.assertEqual(len(data["watches"]), 1)
                self.assertEqual(data["watches"][0]["watch_id"], "svc-log")
                self.assertNotIn(str(log_path), raw)
                self.assertNotIn('"path"', raw)

                # Default watch_id when omitted -> first configured watch
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/logs/tail?level=WARN", timeout=2) as r:
                    dflt = json.loads(r.read().decode("utf-8"))
                self.assertEqual(dflt["watch_id"], "svc-log")
                self.assertEqual(len(dflt["lines"]), 1)
                self.assertIn("slow query", dflt["lines"][0])

                # Clamp limit above 500 and below 1
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/logs/tail?limit=9999", timeout=2) as r:
                    clamped = json.loads(r.read().decode("utf-8"))
                self.assertEqual(len(clamped["lines"]), 6)
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/logs/tail?limit=0", timeout=2) as r:
                    clamped_low = json.loads(r.read().decode("utf-8"))
                self.assertEqual(len(clamped_low["lines"]), 1)
            finally:
                cp.stop_http()
                cp.storage.close()

    def test_logs_tail_rejects_unknown_and_traversal_watch_id(self) -> None:
        """Unknown or path-traversal watch_id returns HTTP 404 without reading arbitrary files."""
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "svc.log"
            log_path.write_text("INFO ok\n", encoding="utf-8")
            port = _free_port()
            cfg = SentinelConfig(
                server_host="127.0.0.1",
                server_port=port,
                db_path=":memory:",
                log_watches=[LogWatchConfig("svc-log", "n1", "svc", str(log_path))],
            )
            cp = ControlPlane(cfg, Storage(":memory:"))
            httpd = cp.start_http(eval_interval_sec=60.0)
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            try:
                for bad in ("../../etc/passwd", "does-not-exist", str(log_path)):
                    req = f"http://127.0.0.1:{port}/api/logs/tail?watch_id=" + urllib.parse.quote(bad, safe="")
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(req, timeout=2)
                    self.assertEqual(ctx.exception.code, 404)
                    body = json.loads(ctx.exception.read().decode("utf-8"))
                    self.assertEqual(body, {"error": "unknown watch_id"})
            finally:
                cp.stop_http()
                cp.storage.close()

    def test_logs_tail_bounded_read_on_large_file(self) -> None:
        """A >100 KB log file is tail-read in bounded 64 KB chunks with truncated=True."""
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "big.log"
            lines = [f"INFO filler line {i:05d} " + ("x" * 60) for i in range(1600)]
            lines.append("ERROR final tail marker")
            log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            self.assertGreater(log_path.stat().st_size, 100 * 1024)
            cfg = SentinelConfig(
                db_path=":memory:",
                log_watches=[LogWatchConfig("big-log", "n1", "svc", str(log_path))],
            )
            cp = ControlPlane(cfg, Storage(":memory:"))
            try:
                data = cp.get_logs_tail(watch_id="big-log", limit=500)
                self.assertTrue(data["truncated"])
                self.assertTrue(data["exists"])
                self.assertEqual(len(data["lines"]), 500)
                self.assertEqual(data["lines"][-1], "ERROR final tail marker")
                self.assertNotIn(lines[0], data["lines"])
                self.assertGreater(data["size_mb"], 0.1)

                # Empty whitelist degrades gracefully to empty arrays
                cp_empty = ControlPlane(SentinelConfig(db_path=":memory:"), Storage(":memory:"))
                try:
                    empty = cp_empty.get_logs_tail()
                    self.assertEqual(empty["watches"], [])
                    self.assertEqual(empty["lines"], [])
                    self.assertIsNone(empty["fallback_summary"])
                finally:
                    cp_empty.storage.close()
            finally:
                cp.storage.close()

    def test_log_viewer_ui_elements_and_hook(self) -> None:
        """GET / serves the lightweight Log Viewer panel wired to /api/logs/tail."""
        port = _free_port()
        cfg = SentinelConfig(server_host="127.0.0.1", server_port=port, db_path=":memory:")
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as r:
                html = r.read().decode("utf-8")
            for needle in (
                "Logs (Read-Only Tail)",
                "/api/logs/tail",
                'id="log-watch"',
                'id="log-level"',
                'id="log-q"',
                'id="log-lines"',
                "log-err",
                "log-warn",
                "max-height:260px",
            ):
                self.assertIn(needle, html)
            self.assertNotIn("<script src", html)
        finally:
            cp.stop_http()
            cp.storage.close()

    def test_circuit_breaker_and_open_incident_survive_restart(self) -> None:
        """OPEN circuit breaker and open incident rehydrate from SQLite across ControlPlane restarts."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "persist.db"
            cfg = SentinelConfig(
                db_path=str(db_path),
                local_node_id="edge-1",
                nodes={"edge-1": NodeConfig("edge-1", "always_on", 60)},
                probes=[ProbeConfig("svc-p", "edge-1", "http", "http://127.0.0.1:9/h", tier=1, restart_cmd="exit 1")],
            )
            st1 = Storage(db_path)
            rem1 = Remediator(cfg, st1, max_failures=2, cooldown_sec=0.0, verify_probes=1, verify_interval_sec=0.0, probe_runner=lambda _p: False, cmd_runner=lambda _c, _w: 1)
            cp1 = ControlPlane(cfg, st1, rem1)
            base = 1700010000.0
            try:
                st1.upsert_node("edge-1", "always_on", base + 60, "online")
                for i in range(3):
                    ts = base + i * 10.0
                    st1.insert_metrics([{"ts": ts, "node_id": "edge-1", "service_id": "svc-p", "metric": "probe_up", "value": 0.0}])
                    cp1.run_evaluation_cycle(now_ts=ts)
                self.assertEqual(rem1.get_breaker("svc-p").state, "OPEN")
                self.assertEqual(len(st1.list_open_incidents()), 1)
            finally:
                st1.close()

            st2 = Storage(db_path)
            rem2 = Remediator(cfg, st2, max_failures=2, cooldown_sec=0.0, verify_probes=1, verify_interval_sec=0.0, probe_runner=lambda _p: True, cmd_runner=lambda _c, _w: 0)
            cp2 = ControlPlane(cfg, st2, rem2)
            try:
                self.assertEqual(rem2.get_breaker("svc-p").state, "OPEN")
                self.assertIn("svc-p", cp2._open_incidents)
                for i in range(2):
                    ts = base + 40.0 + i * 10.0
                    st2.insert_metrics([{"ts": ts, "node_id": "edge-1", "service_id": "svc-p", "metric": "probe_up", "value": 1.0}])
                    cp2.run_evaluation_cycle(now_ts=ts)
                incs = st2.list_incidents(5)
                self.assertEqual(len(incs), 1)
                self.assertEqual(incs[0]["status"], "resolved")
                self.assertIsNotNone(incs[0]["mttr_sec"])
                rem2.reset_breaker("svc-p")
                self.assertEqual(st2.list_circuit_breakers(), [])
            finally:
                st2.close()

    def test_no_false_hysteresis_and_agent_probe_interval(self) -> None:
        """Repeated evals without a new sample do not advance streak; Agent honors probe.interval_sec."""
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"n1": NodeConfig("n1", "always_on", 60)},
            probes=[
                ProbeConfig("fast-svc", "n1", "tcp", "127.0.0.1:1", interval_sec=1.0, timeout_sec=0.05),
                ProbeConfig("slow-svc", "n1", "tcp", "127.0.0.1:1", interval_sec=60.0, timeout_sec=0.05),
            ],
        )
        st = Storage(":memory:")
        slo = SLOEngine(cfg, st, min_fail_streak=2, min_ok_streak=2)
        try:
            t0 = 1700020000.0
            st.upsert_node("n1", "always_on", t0 + 50, "online")
            st.insert_metrics([{"ts": t0, "node_id": "n1", "service_id": "fast-svc", "metric": "probe_up", "value": 0.0}])
            for dt in (0.0, 2.0, 4.0):
                res = {e.service_id: e for e in slo.evaluate_all(t0 + dt)}
                self.assertEqual(res["fast-svc"].status, "healthy")
            st.insert_metrics([{"ts": t0 + 5.0, "node_id": "n1", "service_id": "fast-svc", "metric": "probe_up", "value": 0.0}])
            res2 = {e.service_id: e for e in slo.evaluate_all(t0 + 5.0)}
            self.assertEqual(res2["fast-svc"].status, "firing")
        finally:
            st.close()

        ag = SentinelAgent(cfg, "n1")
        ag.collect_once(now_ts=1000.0)
        b1 = ag.metric_buffer.drain(100)
        self.assertTrue(any(m["service_id"] == "slow-svc" for m in b1))
        ag.collect_once(now_ts=1005.0)
        b2 = ag.metric_buffer.drain(100)
        self.assertTrue(any(m["service_id"] == "fast-svc" for m in b2))
        self.assertFalse(any(m["service_id"] == "slow-svc" for m in b2))

    def test_parent_node_suppression_dag_cycle_and_local_node_boundary(self) -> None:
        """parent_node down suppresses child node/probes; load_config rejects DAG cycles and remote tier=1."""
        from sentinel_core.model import load_config

        cfg = SentinelConfig(
            db_path=":memory:",
            local_node_id="nas-root",
            nodes={
                "nas-root": NodeConfig("nas-root", "always_on", 30),
                "child-edge": NodeConfig("child-edge", "always_on", 30, parent_node="nas-root"),
            },
            probes=[
                ProbeConfig("child-api", "child-edge", "http", "http://127.0.0.1:9/h", tier=2),
            ],
            log_watches=[
                LogWatchConfig("remote-log", "child-edge", "child-api", "/etc/hosts"),
            ],
        )
        st = Storage(":memory:")
        cp = ControlPlane(cfg, st)
        try:
            t0 = 1700030000.0
            st.upsert_node("nas-root", "always_on", t0, "online")
            st.upsert_node("child-edge", "always_on", t0 + 50, "online")
            evals = {e.service_id: e for e in cp.slo.evaluate_all(t0 + 60)}
            self.assertEqual(evals["child-api"].status, "suppressed")
            self.assertEqual(evals["child-api"].suppressed_by, "node:nas-root:down")

            tail = cp.get_logs_tail(watch_id="remote-log")
            self.assertFalse(tail["exists"])
            self.assertEqual(tail["lines"], [])
        finally:
            st.close()

        with tempfile.TemporaryDirectory() as tmp:
            cyc = Path(tmp) / "cycle.json"
            cyc.write_text(json.dumps({
                "nodes": [{"node_id": "n1"}],
                "probes": [
                    {"service_id": "a", "node_id": "n1", "kind": "http", "target": "http://127.0.0.1:1", "depends_on": ["b"]},
                    {"service_id": "b", "node_id": "n1", "kind": "http", "target": "http://127.0.0.1:2", "depends_on": ["a"]},
                ],
            }), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_config(cyc)

            rem_cfg = Path(tmp) / "remote_tier1.json"
            rem_cfg.write_text(json.dumps({
                "local_node_id": "nas-root",
                "nodes": [{"node_id": "nas-root"}, {"node_id": "peer-node"}],
                "probes": [
                    {"service_id": "peer-api", "node_id": "peer-node", "kind": "http", "target": "http://127.0.0.1:1", "tier": 1, "restart_cmd": "true"},
                ],
            }), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_config(rem_cfg)

    def test_edge_triggered_log_alerts_and_webhook_coverage(self) -> None:
        """LogWatch writes remediation_events only on state transition; webhooks cover node/breaker/log."""
        notes = []
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"n1": NodeConfig("n1", "always_on", 30)},
            probes=[ProbeConfig("svc-w", "n1", "http", "http://127.0.0.1:9/h", tier=1, restart_cmd="exit 1")],
            log_watches=[LogWatchConfig("w-log", "n1", "svc-w", "/tmp/unused.log", max_size_mb=1.0)],
        )
        st = Storage(":memory:")
        rem = Remediator(cfg, st, max_failures=1, cooldown_sec=0.0, verify_probes=1, verify_interval_sec=0.0, probe_runner=lambda _p: False, cmd_runner=lambda _c, _w: 1, notifier=notes.append)
        cp = ControlPlane(cfg, st, rem)
        cp._notify_webhook = notes.append  # type: ignore[method-assign]
        rem._notifier = notes.append
        try:
            t0 = 1700040000.0
            st.upsert_node("n1", "always_on", t0 + 20, "online")
            st.insert_metrics([{"ts": t0, "node_id": "n1", "service_id": "svc-w", "metric": "log_size_mb", "value": 5.0}])
            for dt in (0.0, 5.0, 10.0):
                cp.run_evaluation_cycle(now_ts=t0 + dt)
            log_rems = [r for r in st.list_remediations(50) if r["action"] == "log_threshold_alert"]
            self.assertEqual(len(log_rems), 1)
            self.assertTrue(any("[LOG ALERT]" in m for m in notes))

            for i in range(2):
                ts = t0 + 11.0 + i
                st.insert_metrics([{"ts": ts, "node_id": "n1", "service_id": "svc-w", "metric": "probe_up", "value": 0.0}])
                cp.run_evaluation_cycle(now_ts=ts)
            self.assertTrue(any("[BREAKER OPEN]" in m for m in notes))

            cp.run_evaluation_cycle(now_ts=t0 + 100.0)
            self.assertTrue(any("[NODE DOWN]" in m for m in notes))
        finally:
            st.close()

    def test_api_token_auth_and_post_body_limit(self) -> None:
        """Bearer api_token protects /api/* and /metrics while leaving /health open; >1MiB POST returns 413."""
        port = _free_port()
        cfg = SentinelConfig(
            server_host="127.0.0.1",
            server_port=port,
            db_path=":memory:",
            api_token="secret-edge-token",
            nodes={"n1": NodeConfig("n1")},
        )
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as r:
                self.assertEqual(r.getcode(), 200)

            for path in ("/api/status", "/metrics"):
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=2)
                self.assertEqual(ctx.exception.code, 401)

            req = urllib.request.Request(f"http://127.0.0.1:{port}/api/status", headers={"Authorization": "Bearer secret-edge-token"})
            with urllib.request.urlopen(req, timeout=2) as r:
                self.assertEqual(r.getcode(), 200)

            ag = SentinelAgent(cfg, "n1", f"http://127.0.0.1:{port}")
            ag.metric_buffer.push_many([{"ts": time.time(), "node_id": "n1", "service_id": "host", "metric": "host_load1", "value": 0.5}])
            self.assertTrue(ag.flush_once())

            import http.client
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                conn.putrequest("POST", "/api/ingest")
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Authorization", "Bearer secret-edge-token")
                conn.putheader("Content-Length", str(1_048_577))
                conn.endheaders()
                resp = conn.getresponse()
                self.assertEqual(resp.status, 413)
            finally:
                conn.close()
        finally:
            cp.stop_http()
            cp.storage.close()

    def test_cmd_timeout_and_background_loop_resilience_and_ui_fixes(self) -> None:
        """_default_cmd_runner catches TimeoutExpired/OSError; background loops survive errors; UI maps down & token."""
        import subprocess
        from unittest import mock

        with mock.patch("sentinel_core.engine.subprocess.run", side_effect=subprocess.TimeoutExpired("cmd", 30)):
            self.assertEqual(Remediator._default_cmd_runner("sleep 99", None), -1)
        with mock.patch("sentinel_core.engine.subprocess.run", side_effect=OSError("enoent")):
            self.assertEqual(Remediator._default_cmd_runner("missing", None), -1)

        cfg = SentinelConfig(db_path=":memory:", nodes={"n1": NodeConfig("n1")})
        ag = SentinelAgent(cfg, "n1")
        calls = {"n": 0}

        def _flaky_collect(*_a, **_kw) -> int:
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient collect boom")
            return 0

        ag.collect_once = _flaky_collect  # type: ignore[method-assign]
        ag.flush_once = lambda *_a, **_kw: True  # type: ignore[method-assign]
        ag.start_background(interval_sec=0.02)
        try:
            deadline = time.time() + 1.0
            while calls["n"] < 2 and time.time() < deadline:
                time.sleep(0.02)
            self.assertGreaterEqual(calls["n"], 2)
        finally:
            ag.stop()

        html = (Path(__file__).resolve().parent.parent / "sentinel_core" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('s==="down"', html)
        self.assertIn("sentinel_api_token", html)
        self.assertIn("Authorization", html)


if __name__ == "__main__":
    unittest.main()
