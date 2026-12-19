#!/usr/bin/env python3
"""Unified CLI for sentinel-lite: server | agent | demo | chaos | rca."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from typing import List, Optional
import urllib.request

from sentinel_core import __version__
from sentinel_core.chaos import _free_port, run_all_benchmarks
from sentinel_core.engine import Remediator, generate_rca_report
from sentinel_core.model import LogWatchConfig, NodeConfig, ProbeConfig, SentinelConfig, Storage, load_config
from sentinel_core.runtime import ControlPlane, SentinelAgent


def cmd_server(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    cp = ControlPlane(cfg)
    host = args.host or cfg.server_host
    port = args.port if args.port is not None else cfg.server_port
    httpd = cp.start_http(host=host, port=port, eval_interval_sec=args.eval_interval)
    print(f"[sentinel-lite v{__version__}] Control Plane listening on http://{host}:{port} (JSON API + /metrics)")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        cp.stop_http()
        cp.storage.close()
    return 0


def cmd_agent(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    agent = SentinelAgent(cfg, node_id=args.node_id, server_url=args.server_url)
    if args.once:
        n = agent.collect_once()
        ok = agent.flush_once()
        print(json.dumps({"node_id": args.node_id, "collected": n, "flushed": ok}))
        return 0 if ok else 1
    interval = args.interval or cfg.agent_flush_interval_sec
    print(f"[sentinel-lite v{__version__}] Agent node={args.node_id} -> {agent.server_url} (interval={interval}s)")
    agent.start_background(interval_sec=interval)
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        agent.stop()
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    """One-command local demo: starts mock_target + ControlPlane + Agent and injects a semantic HTTP 500."""
    repo_root = Path(__file__).resolve().parent
    mock_script = repo_root / "demo" / "mock_target.py"
    t_port = _free_port()
    cp_port = args.port
    with tempfile.TemporaryDirectory(prefix="sentinel_demo_") as tmp:
        log_file, db_file = Path(tmp) / "demo.log", Path(tmp) / "demo.db"
        proc = subprocess.Popen(
            [sys.executable, str(mock_script), "--host", "127.0.0.1", "--port", str(t_port), "--log-file", str(log_file)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        cp = agent = None
        try:
            time.sleep(0.4)
            recover_cmd = f"{sys.executable} -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:{t_port}/chaos?mode=ok', timeout=2)\""
            cfg = SentinelConfig(
                server_host="127.0.0.1", server_port=cp_port, db_path=str(db_file),
                nodes={"demo-node": NodeConfig("demo-node", "always_on", 30)},
                probes=[ProbeConfig("demo-api", "demo-node", "http", f"http://127.0.0.1:{t_port}/health", interval_sec=0.25, tier=1, restart_cmd=recover_cmd)],
                log_watches=[LogWatchConfig("w-demo", "demo-node", "demo-api", str(log_file), max_size_mb=5.0, tail_lines=20)],
            )
            st = Storage(cfg.db_path)
            cp = ControlPlane(cfg, st, Remediator(cfg, st, cooldown_sec=1.0, verify_probes=2, verify_interval_sec=0.1))
            httpd = cp.start_http(eval_interval_sec=0.3)
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            agent = SentinelAgent(cfg, "demo-node", f"http://127.0.0.1:{cp_port}")
            agent.start_background(interval_sec=0.25)

            print(f"[demo] Control Plane: http://127.0.0.1:{cp_port}/api/status | /metrics")
            print(f"[demo] Mock Target:   http://127.0.0.1:{t_port}/health")
            time.sleep(0.6)
            print("[demo] Injecting HTTP 500 semantic failure (process stays alive)...")
            with urllib.request.urlopen(f"http://127.0.0.1:{t_port}/chaos?mode=fail", timeout=2):
                pass
            time.sleep(max(2.0, args.duration))
            print(json.dumps({"status": cp.status_snapshot(), "incidents": cp.storage.list_incidents(3)}, ensure_ascii=False, indent=2))
            return 0
        finally:
            if agent:
                agent.stop()
            if cp:
                cp.stop_http()
                cp.storage.close()
            proc.terminate()
            proc.wait(timeout=3)


def cmd_chaos(args: argparse.Namespace) -> int:
    report = run_all_benchmarks()
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"sentinel-lite v{__version__} Chaos Benchmark Suite")
        print(f"Process RSS: {report['process_rss_mb']} MB (<40MB: {report['rss_under_40mb']})")
        for b in report["benchmarks"]:
            mark = "PASS" if b["passed"] else "FAIL"
            print(f"  [{mark}] {b['scenario']}: {json.dumps(b, ensure_ascii=False)}")
        print(f"Overall: {'ALL PASSED' if report['all_passed'] else 'FAILED'}")
    return 0 if report["all_passed"] else 1


def cmd_rca(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    st = Storage(cfg.db_path)
    try:
        print(generate_rca_report(cfg, st, args.service, use_llm=not args.no_llm))
    finally:
        st.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="sentinel.py", description="sentinel-lite edge SRE CLI")
    sub = p.add_subparsers(dest="command", required=True)

    ps = sub.add_parser("server", help="Run headless Control Plane (JSON API + /metrics)")
    ps.add_argument("--config", required=True)
    ps.add_argument("--host", default=None)
    ps.add_argument("--port", type=int, default=None)
    ps.add_argument("--eval-interval", type=float, default=5.0)
    ps.set_defaults(func=cmd_server)

    pa = sub.add_parser("agent", help="Run zero-dependency edge Agent")
    pa.add_argument("--config", required=True)
    pa.add_argument("--node-id", required=True)
    pa.add_argument("--server-url", default=None)
    pa.add_argument("--interval", type=float, default=None)
    pa.add_argument("--once", action="store_true")
    pa.set_defaults(func=cmd_agent)

    pd = sub.add_parser("demo", help="Run one-command local semantic-failure self-healing demo")
    pd.add_argument("--port", type=int, default=8799)
    pd.add_argument("--duration", type=float, default=3.0)
    pd.set_defaults(func=cmd_demo)

    pc = sub.add_parser("chaos", help="Run 4 automated chaos benchmarks and report MTTR/noise-reduction")
    pc.add_argument("--json", action="store_true")
    pc.set_defaults(func=cmd_chaos)

    pr = sub.add_parser("rca", help="Generate Markdown RCA report for a service")
    pr.add_argument("--config", required=True)
    pr.add_argument("--service", required=True)
    pr.add_argument("--no-llm", action="store_true")
    pr.set_defaults(func=cmd_rca)
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
