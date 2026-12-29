"""Zero-dependency, W3C traceparent-compatible dual-mode Trace SDK with Anomaly-First Sampling.

Supports both:
- Local batch-job phase spans (e.g., quote fetch -> ledger write -> reconcile)
- Cross-process HTTP propagation via W3C `traceparent` headers

Can be imported from `sentinel_core.tracing` or copied standalone into any Python 3.8+ edge workload.
"""

from __future__ import annotations

from collections import deque
from contextvars import ContextVar
import hashlib
import json
import os
import re
import socket
import threading
import time
from typing import Any, Deque, Dict, Iterator, List, Optional, Tuple
import urllib.error
import urllib.request

_TRACEPARENT_RE = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
_CURRENT_SPAN: ContextVar[Optional[Tuple[str, str]]] = ContextVar("sentinel_current_span", default=None)


def new_trace_id() -> str:
    """Generate a 128-bit (32 lowercase hex) W3C trace ID."""
    return os.urandom(16).hex()


def new_span_id() -> str:
    """Generate a 64-bit (16 lowercase hex) W3C span ID."""
    return os.urandom(8).hex()


def format_traceparent(trace_id: str, span_id: str, sampled: bool = True) -> str:
    """Format a W3C Trace Context `traceparent` header value."""
    flags = "01" if sampled else "00"
    return f"00-{trace_id.lower()}-{span_id.lower()}-{flags}"


def parse_traceparent(header: Optional[str]) -> Optional[Tuple[str, str, str]]:
    """Parse a W3C `traceparent` header into (trace_id, parent_span_id, flags), or None if invalid."""
    if not header or not isinstance(header, str):
        return None
    m = _TRACEPARENT_RE.match(header.strip().lower())
    if not m:
        return None
    trace_id, parent_span_id, flags = m.group(1), m.group(2), m.group(3)
    if trace_id == "0" * 32 or parent_span_id == "0" * 16:
        return None
    return trace_id, parent_span_id, flags


def deterministic_sample(trace_id: str, sample_rate: float) -> bool:
    """Consistent hash-based sampling per trace_id so parent/child spans make the same decision."""
    if sample_rate <= 0.0:
        return False
    if sample_rate >= 1.0:
        return True
    digest = hashlib.sha256(trace_id.encode("ascii", errors="ignore")).digest()
    bucket = int.from_bytes(digest[:4], "big") / float(0xFFFFFFFF)
    return bucket < sample_rate


def is_anomalous_span(span: Dict[str, Any], slow_threshold_ms: float) -> bool:
    """Return True if the span is an error or exceeds the slow latency threshold."""
    if str(span.get("status", "ok")).lower() == "error":
        return True
    try:
        return float(span.get("duration_ms", 0.0)) >= float(slow_threshold_ms)
    except (TypeError, ValueError):
        return False


def to_otlp_json(spans: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Export spans into an OTLP/JSON-compatible payload for Jaeger/Tempo/SkyWalking ingestion."""
    by_service: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for sp in spans:
        key = (str(sp.get("service_id", "unknown")), str(sp.get("node_id", "unknown")))
        by_service.setdefault(key, []).append(sp)

    resource_spans: List[Dict[str, Any]] = []
    for (service_id, node_id), group in by_service.items():
        otlp_spans: List[Dict[str, Any]] = []
        for sp in group:
            start_ns = int(float(sp.get("start_ts", 0.0)) * 1_000_000_000)
            dur_ns = int(max(0.0, float(sp.get("duration_ms", 0.0))) * 1_000_000)
            attrs = sp.get("attributes") or {}
            if isinstance(attrs, str):
                try:
                    attrs = json.loads(attrs)
                except Exception:
                    attrs = {}
            otlp_attrs = [
                {"key": str(k), "value": {"stringValue": str(v)}}
                for k, v in attrs.items()
            ]
            status_code = 2 if str(sp.get("status", "ok")).lower() == "error" else 1
            otlp_spans.append({
                "traceId": str(sp.get("trace_id", "")),
                "spanId": str(sp.get("span_id", "")),
                "parentSpanId": str(sp.get("parent_span_id", "")),
                "name": str(sp.get("name", "")),
                "kind": str(sp.get("kind", "internal")),
                "startTimeUnixNano": str(start_ns),
                "endTimeUnixNano": str(start_ns + dur_ns),
                "attributes": otlp_attrs,
                "status": {"code": status_code, "message": str(sp.get("error_msg", ""))},
            })
        resource_spans.append({
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": service_id}},
                    {"key": "host.name", "value": {"stringValue": node_id}},
                ]
            },
            "scopeSpans": [
                {
                    "scope": {"name": "sentinel-lite.tracing", "version": "1.0"},
                    "spans": otlp_spans,
                }
            ],
        })
    return {"resourceSpans": resource_spans}


class SpanContext:
    """Active span handle returned by `Tracer.start_span(...)`."""

    def __init__(
        self,
        tracer: "Tracer",
        name: str,
        kind: str = "internal",
        trace_id: Optional[str] = None,
        parent_span_id: str = "",
        attributes: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._tracer = tracer
        self.trace_id = trace_id or new_trace_id()
        self.span_id = new_span_id()
        self.parent_span_id = parent_span_id
        self.name = name
        self.kind = kind
        self.attributes: Dict[str, Any] = dict(attributes or {})
        self.status = "ok"
        self.error_msg = ""
        self.start_ts = time.time()
        self._t0 = time.monotonic()
        self.duration_ms = 0.0
        self._token: Any = None
        self._ended = False

    @property
    def traceparent(self) -> str:
        return format_traceparent(self.trace_id, self.span_id, sampled=True)

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[str(key)] = value

    def set_error(self, err: Any) -> None:
        self.status = "error"
        self.error_msg = f"{type(err).__name__}: {err}" if isinstance(err, BaseException) else str(err)

    def inject_headers(self, headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        out = dict(headers or {})
        out["traceparent"] = self.traceparent
        return out

    def to_dict(self) -> Dict[str, Any]:
        return {
            "span_id": self.span_id,
            "trace_id": self.trace_id,
            "parent_span_id": self.parent_span_id,
            "node_id": self._tracer.node_id,
            "service_id": self._tracer.service_id,
            "name": self.name,
            "kind": self.kind,
            "start_ts": self.start_ts,
            "duration_ms": round(self.duration_ms, 3),
            "status": self.status,
            "error_msg": self.error_msg[:300],
            "attributes": self.attributes,
        }

    def __enter__(self) -> "SpanContext":
        self._token = _CURRENT_SPAN.set((self.trace_id, self.span_id))
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, _exc_tb: Any) -> bool:
        if exc_val is not None:
            self.set_error(exc_val)
        self.end()
        if self._token is not None:
            _CURRENT_SPAN.reset(self._token)
            self._token = None
        return False

    def end(self) -> Dict[str, Any]:
        if not self._ended:
            self.duration_ms = (time.monotonic() - self._t0) * 1000.0
            self._ended = True
            self._tracer.record_span(self.to_dict())
        return self.to_dict()


class Tracer:
    """Lightweight edge Tracer with Anomaly-First Sampling and bounded non-blocking buffer."""

    def __init__(
        self,
        service_id: str,
        node_id: str,
        endpoint: Optional[str] = None,
        slow_threshold_ms: float = 500.0,
        normal_sample_rate: float = 0.05,
        max_buffer_size: int = 500,
        api_token: Optional[str] = None,
    ) -> None:
        if max_buffer_size <= 0:
            raise ValueError("max_buffer_size must be positive")
        self.service_id = service_id
        self.node_id = node_id
        self.endpoint = endpoint.rstrip("/") if endpoint else None
        self.slow_threshold_ms = float(slow_threshold_ms)
        self.normal_sample_rate = float(normal_sample_rate)
        self.max_buffer_size = int(max_buffer_size)
        self.api_token = api_token

        self._lock = threading.Lock()
        self._buffer: Deque[Dict[str, Any]] = deque()
        self._dropped_count = 0
        self._sampled_out_count = 0

    @property
    def dropped_count(self) -> int:
        with self._lock:
            return self._dropped_count

    @property
    def sampled_out_count(self) -> int:
        with self._lock:
            return self._sampled_out_count

    def buffered_count(self) -> int:
        with self._lock:
            return len(self._buffer)

    def start_span(
        self,
        name: str,
        kind: str = "internal",
        traceparent: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> SpanContext:
        """Start a span linked to explicit `traceparent` or current ContextVar parent."""
        trace_id: Optional[str] = None
        parent_span_id = ""
        parsed = parse_traceparent(traceparent)
        if parsed:
            trace_id, parent_span_id, _ = parsed
        else:
            cur = _CURRENT_SPAN.get()
            if cur is not None:
                trace_id, parent_span_id = cur
        return SpanContext(
            tracer=self,
            name=name,
            kind=kind,
            trace_id=trace_id,
            parent_span_id=parent_span_id,
            attributes=attributes,
        )

    def extract_and_start_span(
        self,
        name: str,
        headers: Dict[str, str],
        kind: str = "server",
        attributes: Optional[Dict[str, Any]] = None,
    ) -> SpanContext:
        """Extract case-insensitive W3C `traceparent` from HTTP headers and start a server span."""
        tp = None
        for k, v in (headers or {}).items():
            if k.lower() == "traceparent":
                tp = v
                break
        return self.start_span(name=name, kind=kind, traceparent=tp, attributes=attributes)

    def record_span(self, span: Dict[str, Any]) -> bool:
        """Apply Anomaly-First Sampling and enqueue into bounded buffer (evicting normal spans first)."""
        anomalous = is_anomalous_span(span, self.slow_threshold_ms)
        if not anomalous and not deterministic_sample(str(span.get("trace_id", "")), self.normal_sample_rate):
            with self._lock:
                self._sampled_out_count += 1
            return False

        with self._lock:
            if len(self._buffer) >= self.max_buffer_size:
                if anomalous:
                    # Prefer evicting an older non-anomalous span before dropping an anomalous one.
                    evicted = False
                    for idx, existing in enumerate(self._buffer):
                        if not is_anomalous_span(existing, self.slow_threshold_ms):
                            del self._buffer[idx]
                            self._dropped_count += 1
                            evicted = True
                            break
                    if not evicted:
                        self._buffer.popleft()
                        self._dropped_count += 1
                else:
                    # Under buffer pressure, shed normal fast spans immediately to protect anomalous spans.
                    self._dropped_count += 1
                    return False
            self._buffer.append(span)
            return True

    def drain(self, max_items: int = 200) -> List[Dict[str, Any]]:
        if max_items <= 0:
            return []
        with self._lock:
            n = min(max_items, len(self._buffer))
            return [self._buffer.popleft() for _ in range(n)]

    def flush(self, max_batch: int = 200, timeout_sec: float = 2.0) -> bool:
        """Batch-flush buffered spans to Sentinel Control Plane `/api/traces/ingest`."""
        batch = self.drain(max_batch)
        if not batch:
            return True
        if not self.endpoint:
            return False
        url = self.endpoint if self.endpoint.endswith("/api/traces/ingest") else f"{self.endpoint}/api/traces/ingest"
        payload = {"spans": batch, "pre_sampled": True}
        headers = {"Content-Type": "application/json"}
        if self.api_token:
            headers["Authorization"] = f"Bearer {self.api_token}"
        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                if 200 <= resp.getcode() < 300:
                    return True
        except (urllib.error.URLError, socket.timeout, TimeoutError, OSError):
            pass
        # Requeue failed batch respecting capacity
        with self._lock:
            for item in reversed(batch):
                if len(self._buffer) >= self.max_buffer_size:
                    self._dropped_count += 1
                else:
                    self._buffer.appendleft(item)
        return False
