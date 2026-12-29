"""Unit & integration tests for dual-mode lightweight tracing (ADR-0002 & ADR-0003)."""

from __future__ import annotations

import json
import threading
import time
import unittest
import urllib.error
import urllib.request

from sentinel_core.chaos import _free_port, bench_anomaly_first_tracing
from sentinel_core.engine import generate_rca_report
from sentinel_core.model import NodeConfig, ProbeConfig, SentinelConfig, Storage
from sentinel_core.runtime import ControlPlane
from sentinel_core.tracing import (
    Tracer,
    format_traceparent,
    new_span_id,
    new_trace_id,
    parse_traceparent,
    to_otlp_json,
)


class TestTracingSDKAndControlPlane(unittest.TestCase):
    def test_w3c_traceparent_roundtrip_and_validation(self) -> None:
        tid, sid = new_trace_id(), new_span_id()
        tp = format_traceparent(tid, sid, sampled=True)
        parsed = parse_traceparent(tp)
        self.assertEqual(parsed, (tid, sid, "01"))
        # Reject invalid / all-zero traceparent
        self.assertIsNone(parse_traceparent("invalid"))
        self.assertIsNone(parse_traceparent(f"00-{'0'*32}-{sid}-01"))
        self.assertIsNone(parse_traceparent(f"00-{tid}-{'0'*16}-01"))

    def test_batch_job_nested_spans_and_error_capture(self) -> None:
        tracer = Tracer("batch-worker", "edge-nas", normal_sample_rate=1.0, slow_threshold_ms=500.0)
        with tracer.start_span("daily_sync", kind="job") as root:
            with tracer.start_span("fetch_records", kind="job", attributes={"items": 30}) as c1:
                self.assertEqual(c1.trace_id, root.trace_id)
                self.assertEqual(c1.parent_span_id, root.span_id)
            with self.assertRaises(RuntimeError):
                with tracer.start_span("write_db", kind="job") as c2:
                    self.assertEqual(c2.trace_id, root.trace_id)
                    self.assertEqual(c2.parent_span_id, root.span_id)
                    raise RuntimeError("disk full")

        spans = tracer.drain(10)
        self.assertEqual(len(spans), 3)
        by_name = {s["name"]: s for s in spans}
        self.assertEqual(by_name["fetch_records"]["status"], "ok")
        self.assertEqual(by_name["write_db"]["status"], "error")
        self.assertIn("disk full", by_name["write_db"]["error_msg"])
        self.assertEqual(by_name["daily_sync"]["status"], "ok")

        # OTLP/JSON export sanity check
        otlp = to_otlp_json(spans)
        self.assertEqual(len(otlp["resourceSpans"]), 1)
        otlp_spans = otlp["resourceSpans"][0]["scopeSpans"][0]["spans"]
        self.assertEqual(len(otlp_spans), 3)

    def test_cross_process_http_traceparent_propagation(self) -> None:
        gw_tracer = Tracer("api-gw", "edge-nas", normal_sample_rate=1.0)
        be_tracer = Tracer("order-svc", "edge-nas", normal_sample_rate=1.0)

        with gw_tracer.start_span("GET /orders", kind="server") as gw_span:
            headers = gw_span.inject_headers({"X-Test": "1"})
            self.assertIn("traceparent", headers)
            with be_tracer.extract_and_start_span("db_query", headers, kind="server") as be_span:
                self.assertEqual(be_span.trace_id, gw_span.trace_id)
                self.assertEqual(be_span.parent_span_id, gw_span.span_id)

        all_spans = gw_tracer.drain(10) + be_tracer.drain(10)
        self.assertEqual(len(all_spans), 2)
        self.assertEqual(len({s["trace_id"] for s in all_spans}), 1)

    def test_anomaly_first_sampling_evicts_normal_before_error(self) -> None:
        tracer = Tracer("svc", "node1", slow_threshold_ms=500.0, normal_sample_rate=1.0, max_buffer_size=5)
        now = time.time()
        # Fill buffer with 5 normal spans
        for i in range(5):
            tracer.record_span({
                "span_id": new_span_id(), "trace_id": new_trace_id(), "parent_span_id": "",
                "node_id": "node1", "service_id": "svc", "name": f"ok_{i}", "kind": "internal",
                "start_ts": now + i, "duration_ms": 10.0, "status": "ok", "error_msg": "", "attributes": {},
            })
        # Push 2 error spans -> must evict normal spans and retain both error spans
        err_ids = []
        for i in range(2):
            sid = new_span_id()
            err_ids.append(sid)
            tracer.record_span({
                "span_id": sid, "trace_id": new_trace_id(), "parent_span_id": "",
                "node_id": "node1", "service_id": "svc", "name": f"err_{i}", "kind": "internal",
                "start_ts": now + 10 + i, "duration_ms": 20.0, "status": "error", "error_msg": "boom", "attributes": {},
            })
        # Push another normal span under full buffer -> shed immediately
        kept_normal = tracer.record_span({
            "span_id": new_span_id(), "trace_id": new_trace_id(), "parent_span_id": "",
            "node_id": "node1", "service_id": "svc", "name": "ok_extra", "kind": "internal",
            "start_ts": now + 20, "duration_ms": 5.0, "status": "ok", "error_msg": "", "attributes": {},
        })
        self.assertFalse(kept_normal)
        drained = tracer.drain(10)
        self.assertEqual(len(drained), 5)
        drained_ids = {s["span_id"] for s in drained}
        for eid in err_ids:
            self.assertIn(eid, drained_ids)

    def test_storage_spans_ttl_prune_and_rca_attachment(self) -> None:
        cfg = SentinelConfig(
            db_path=":memory:",
            nodes={"edge-nas": NodeConfig("edge-nas")},
            probes=[ProbeConfig("batch-worker", "edge-nas", "http", "http://127.0.0.1:18080/health", tier=2)],
            trace_slow_threshold_ms=500.0,
        )
        st = Storage(":memory:")
        try:
            now = time.time()
            old_ts = now - 8 * 86400
            tid_err = new_trace_id()
            st.insert_spans([
                {
                    "span_id": new_span_id(), "trace_id": new_trace_id(), "parent_span_id": "",
                    "node_id": "edge-nas", "service_id": "batch-worker", "name": "expired_span",
                    "kind": "job", "start_ts": old_ts, "duration_ms": 900.0, "status": "ok",
                },
                {
                    "span_id": new_span_id(), "trace_id": tid_err, "parent_span_id": "",
                    "node_id": "edge-nas", "service_id": "batch-worker", "name": "sync_records",
                    "kind": "job", "start_ts": now - 5, "duration_ms": 750.0, "status": "error",
                    "error_msg": "upstream timeout",
                },
            ])
            pruned = st.prune_expired(now_ts=now, retention_days=7)
            self.assertEqual(pruned["pruned_spans"], 1)
            traces = st.list_traces(service_id="batch-worker")
            self.assertEqual(len(traces), 1)
            self.assertEqual(traces[0]["trace_id"], tid_err)

            rca = generate_rca_report(cfg, st, "batch-worker", incident_ts=now, use_llm=False)
            self.assertIn("## Slow & Error Traces", rca)
            self.assertIn(tid_err, rca)
            self.assertIn("upstream timeout", rca)
        finally:
            st.close()

    def test_http_trace_endpoints_auth_and_ui_waterfall(self) -> None:
        port = _free_port()
        cfg = SentinelConfig(
            server_host="127.0.0.1",
            server_port=port,
            db_path=":memory:",
            api_token="secret-trace-tok",
            nodes={"edge-nas": NodeConfig("edge-nas")},
        )
        cp = ControlPlane(cfg, Storage(":memory:"))
        httpd = cp.start_http(eval_interval_sec=60.0)
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        base = f"http://127.0.0.1:{port}"
        try:
            # Unauthorized POST must return 401
            req_unauth = urllib.request.Request(
                f"{base}/api/traces/ingest",
                data=json.dumps({"spans": []}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req_unauth, timeout=2)
            self.assertEqual(ctx.exception.code, 401)

            # Flush real trace via Tracer SDK with token
            tracer = Tracer("batch-worker", "edge-nas", endpoint=base, api_token="secret-trace-tok", normal_sample_rate=1.0)
            with tracer.start_span("sync_job", kind="job") as root:
                tid = root.trace_id
                with tracer.start_span("fetch_data", kind="job"):
                    pass
            self.assertTrue(tracer.flush())

            headers = {"Authorization": "Bearer secret-trace-tok"}
            with urllib.request.urlopen(urllib.request.Request(f"{base}/api/traces", headers=headers), timeout=2) as r:
                data = json.loads(r.read().decode("utf-8"))
            self.assertEqual(len(data["traces"]), 1)
            self.assertEqual(data["traces"][0]["trace_id"], tid)

            with urllib.request.urlopen(urllib.request.Request(f"{base}/api/traces/detail?trace_id={tid}", headers=headers), timeout=2) as r:
                detail = json.loads(r.read().decode("utf-8"))
            self.assertEqual(len(detail["spans"]), 2)

            # Prometheus metrics include trace counters
            with urllib.request.urlopen(urllib.request.Request(f"{base}/metrics", headers=headers), timeout=2) as r:
                prom = r.read().decode("utf-8")
            self.assertIn("sentinel_traces_ingested_total 2", prom)

            # UI contains waterfall section & trace->log jump hook
            with urllib.request.urlopen(f"{base}/", timeout=2) as r:
                html = r.read().decode("utf-8")
            self.assertIn('id="traces"', html)
            self.assertIn("viewTraceWaterfall", html)
            self.assertIn("jumpTraceToLogs", html)
        finally:
            cp.stop_http()
            cp.storage.close()

    def test_chaos_scenario_5_anomaly_first_tracing(self) -> None:
        res = bench_anomaly_first_tracing()
        self.assertTrue(res["passed"], f"Chaos scenario 5 failed: {res}")


if __name__ == "__main__":
    unittest.main()
