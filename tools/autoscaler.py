#!/usr/bin/env python3
"""External GPU node autoscaler for Fieldgraph clusters (Python 3 stdlib only).

Polls `fg.edges` and `fg.workers WHERE alive` via `fg sql`, computes desired GPU
nodes, launches on backlog, and reaps idle nodes after `--idle-seconds`.

Example (vast-rentals + `FG_TOKEN=... fg cluster node`):
  python3 tools/autoscaler.py --cluster https://coord.example.com:7700 \\
    --token "$FG_TOKEN" --max-nodes 4 --rows-per-node 1000 --idle-seconds 300 \\
    --launch-cmd "vast-rentals rent --gpu RTX_4090 --onstart 'FG_TOKEN={token} fg cluster node --connect {cluster}'" \\
    --teardown-cmd "vast-rentals release {node}"
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import time

EDGES_SQL = "SELECT COALESCE(SUM(queued), 0) AS queued FROM fg.edges"
WORKERS_SQL = "SELECT host, status FROM fg.workers WHERE alive"
EXAMPLE_LAUNCH = (
    "vast-rentals rent --gpu RTX_4090 --onstart 'FG_TOKEN={token} fg cluster node --connect {cluster}'"
)
EXAMPLE_TEARDOWN = "vast-rentals release {node}"


def run_fg_sql(args: argparse.Namespace, query: str) -> list[dict[str, object]]:
    cmd = [args.fg_bin, "sql", query]
    for flag, val in (("--cluster", args.cluster), ("--project", args.project), ("--store", args.store)):
        if val:
            cmd.extend([flag, val])
    env = {**os.environ, "FG_SQL_FORMAT": "json"}
    if args.token:
        env["FG_TOKEN"] = args.token
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"fg sql failed ({proc.returncode}): {proc.stderr.strip()}")
    return [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]


def poll_cluster(args: argparse.Namespace) -> tuple[int, dict[str, set[str]]]:
    edge_rows = run_fg_sql(args, EDGES_SQL)
    queued = int(edge_rows[0].get("queued") or 0) if edge_rows else 0
    hosts: dict[str, set[str]] = {}
    for row in run_fg_sql(args, WORKERS_SQL):
        host = str(row.get("host") or "").strip()
        status = str(row.get("status") or "").strip().lower()
        if host:
            hosts.setdefault(host, set()).add(status)
    return queued, hosts


def desired_nodes(queued: int, active: int, min_n: int, max_n: int, rows_per_node: int) -> int:
    needed = active if queued <= 0 else max(active, math.ceil(queued / max(1, rows_per_node)))
    return max(min_n, min(max_n, needed))


def run_hook(template: str, ctx: dict[str, str], dry_run: bool, label: str) -> bool:
    cmd = template.format(**ctx)
    if dry_run:
        print(f"[dry-run] {label}: {cmd}", flush=True)
        return True
    print(f"[exec] {label}: {cmd}", flush=True)
    proc = subprocess.run(cmd, shell=True, check=False)
    if proc.returncode != 0:
        print(f"[warn] {label} exited {proc.returncode}", file=sys.stderr, flush=True)
        return False
    return True


def reconcile(
    args: argparse.Namespace,
    idle_since: dict[str, float],
    now: float,
    pending_launches: list[float] | None = None,
) -> None:
    if pending_launches is None:
        pending_launches = []
    boot_grace = max(0.0, float(getattr(args, "boot_grace_seconds", 180.0)))
    pending_launches[:] = [ts for ts in pending_launches if (now - ts) < boot_grace]

    queued, hosts = poll_cluster(args)
    active_hosts: list[str] = []
    idle_hosts: list[str] = []
    for host, statuses in sorted(hosts.items()):
        if any(s not in ("idle", "") for s in statuses):
            active_hosts.append(host)
        else:
            idle_hosts.append(host)

    for host in list(idle_since):
        if host not in hosts or host in active_hosts or queued > 0:
            idle_since.pop(host, None)
    if queued == 0:
        for host in idle_hosts:
            idle_since.setdefault(host, now)

    current = len(hosts)
    pending = len(pending_launches)
    desired = desired_nodes(queued, len(active_hosts), args.min_nodes, args.max_nodes, args.rows_per_node)
    print(
        f"[poll] queued={queued} nodes={current} active={len(active_hosts)} pending={pending} desired={desired}",
        flush=True,
    )

    base_ctx = {
        "cluster": args.cluster or os.environ.get("FG_CLUSTER", ""),
        "token": args.token or os.environ.get("FG_TOKEN", ""),
    }
    if desired > current:
        to_launch = desired - current - pending
        if to_launch <= 0:
            return
        if not args.launch_cmd:
            print(f"[info] need +{to_launch} node(s); pass --launch-cmd (e.g. {EXAMPLE_LAUNCH})", flush=True)
            return
        for idx in range(to_launch):
            ctx = {**base_ctx, "count": str(to_launch), "index": str(idx + 1)}
            if run_hook(args.launch_cmd, ctx, args.dry_run, "launch"):
                pending_launches.append(now)
        return

    if desired < current:
        excess = current - desired
        reapable = [h for h in idle_hosts if h in idle_since and (now - idle_since[h]) >= args.idle_seconds]
        for host in reapable[:excess]:
            if not args.teardown_cmd:
                print(
                    f"[info] idle node {host} ready to reap; pass --teardown-cmd (e.g. {EXAMPLE_TEARDOWN})",
                    flush=True,
                )
                continue
            ctx = {**base_ctx, "node": host, "host": host}
            run_hook(args.teardown_cmd, ctx, args.dry_run, f"teardown({host})")
            idle_since.pop(host, None)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    epilog = (
        "Example hooks (vast-rentals + FG_TOKEN=... fg cluster node):\n"
        f'  --launch-cmd   "{EXAMPLE_LAUNCH}"\n'
        f'  --teardown-cmd "{EXAMPLE_TEARDOWN}"'
    )
    p = argparse.ArgumentParser(
        description="External GPU node autoscaler for Fieldgraph clusters.",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--fg-bin", default="fg", help="Path to fg CLI binary (default: fg)")
    p.add_argument("--cluster", default=os.environ.get("FG_CLUSTER"), help="Coordinator URL")
    p.add_argument("--project", default=os.environ.get("FG_PROJECT"), help="Project name")
    p.add_argument("--store", default=os.environ.get("FG_STORE"), help="Store URI")
    p.add_argument("--token", default=os.environ.get("FG_TOKEN"), help="Cluster join token")
    p.add_argument("--interval", type=float, default=15.0, help="Poll interval in seconds (default: 15)")
    p.add_argument("--min-nodes", type=int, default=0, help="Minimum GPU nodes (default: 0)")
    p.add_argument("--max-nodes", type=int, default=4, help="Maximum GPU nodes (default: 4)")
    p.add_argument("--rows-per-node", type=int, default=1000, help="Queued rows per GPU node (default: 1000)")
    p.add_argument("--idle-seconds", type=float, default=300.0, help="Idle TTL before teardown (default: 300)")
    p.add_argument(
        "--boot-grace-seconds",
        type=float,
        default=180.0,
        help="Grace period in seconds for booting nodes before launching more (default: 180)",
    )
    p.add_argument("--launch-cmd", default="", help="Shell hook to launch a GPU node")
    p.add_argument("--teardown-cmd", default="", help="Shell hook to tear down an idle node")
    p.add_argument("--dry-run", action="store_true", help="Print actions without executing hooks")
    p.add_argument("--once", action="store_true", help="Run a single poll/reconcile pass and exit")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    idle_since: dict[str, float] = {}
    pending_launches: list[float] = []
    while True:
        try:
            reconcile(args, idle_since, time.monotonic(), pending_launches)
        except Exception as exc:
            print(f"[error] {exc}", file=sys.stderr, flush=True)
            if args.once:
                return 1
        if args.once:
            return 0
        time.sleep(max(0.5, args.interval))


if __name__ == "__main__":
    raise SystemExit(main())
