"""Built-in mock microservice target for sentinel-lite demo and chaos testing."""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import sys
import time
from urllib.parse import parse_qs, urlparse


class MockState:
    def __init__(self, log_path: str | None = None) -> None:
        self.mode = "ok"  # ok | fail | latency
        self.delay_sec = 0.0
        self.log_path = log_path


def run_mock_server(host: str, port: int, pid_file: str | None, log_file: str | None) -> None:
    state = MockState(log_path=log_file)
    if pid_file:
        Path(pid_file).parent.mkdir(parents=True, exist_ok=True)
        Path(pid_file).write_text(str(os.getpid()), encoding="utf-8")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                if state.mode == "latency" and state.delay_sec > 0:
                    time.sleep(state.delay_sec)
                if state.mode == "fail":
                    if state.log_path:
                        with open(state.log_path, "a", encoding="utf-8") as f:
                            f.write(
                                f"{time.strftime('%Y-%m-%d %H:%M:%S')} ERROR upstream connection refused on port {port}\n"
                            )
                    body = json.dumps({"status": "error"}).encode("utf-8")
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                body = json.dumps({"status": "ok", "pid": os.getpid()}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if parsed.path == "/chaos":
                qs = parse_qs(parsed.query)
                state.mode = qs.get("mode", ["ok"])[0]
                state.delay_sec = float(qs.get("delay", ["0"])[0])
                body = json.dumps({"mode": state.mode, "delay_sec": state.delay_sec}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            self.send_response(404)
            self.end_headers()

    httpd = ThreadingHTTPServer((host, port), Handler)

    def _handle_sig(*_args: object) -> None:
        httpd.server_close()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _handle_sig)
    httpd.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(description="Mock target service for sentinel-lite")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--pid-file", default=None)
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args()
    run_mock_server(args.host, args.port, args.pid_file, args.log_file)


if __name__ == "__main__":
    main()
