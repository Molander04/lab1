#!/usr/bin/env python3
"""
Benchmark Chord vs Kademlia across the 8-node Docker Compose cluster.

Outputs:
  - Raw per-trial CSV (default: benchmark_results.csv)
  - Compressed summary table text file (default: benchmark_summary.txt)

Can also regenerate the summary table from an existing CSV without rerunning:
  python3 benchmark.py --from-csv benchmark_results.csv
"""

import argparse
import csv
import errno
import os
import pty
import random
import re
import select
import statistics
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

SERVICES = [f"node{i}" for i in range(1, 9)]
ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
ROUTE_RE = re.compile(
    r'route key="([^"]+)" elapsed=(\S+) rounds=(\d+) rpcs=(\d+) ring_steps=(\d+) success=(true|false)'
)
DURATION_RE = re.compile(r"(\d+(?:\.\d+)?)(ns|µs|μs|us|ms|s|m|h)")

UNIT_TO_MS = {
    "ns": 1e-6,
    "µs": 1e-3,
    "μs": 1e-3,
    "us": 1e-3,
    "ms": 1.0,
    "s": 1000.0,
    "m": 60_000.0,
    "h": 3_600_000.0,
}


def parse_go_duration_ms(raw: str) -> float:
    parts = DURATION_RE.findall(raw)
    if not parts:
        raise ValueError(f"Unrecognized Go duration: {raw!r}")
    return sum(float(val) * UNIT_TO_MS[unit] for val, unit in parts)


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (p / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return ordered[lo] * (1 - frac) + ordered[hi] * frac


@dataclass
class Trial:
    protocol: str
    phase: str
    op: str
    node: str
    key: str
    elapsed_ms: Optional[float]
    rounds: Optional[int]
    rpcs: Optional[int]
    ring_steps: Optional[int]
    route_ok: bool
    op_ok: bool
    error: str = ""


class NodeClient:
    """Interactive PTY attachment to a running compose service."""

    def __init__(self, service: str):
        self.service = service
        cid = subprocess.check_output(
            ["docker", "compose", "ps", "-q", service], text=True
        ).strip()
        if not cid:
            raise RuntimeError(f"Service {service} is not running")
        self.master_fd, slave_fd = pty.openpty()
        self.proc = subprocess.Popen(
            ["docker", "attach", "--sig-proxy=false", cid],
            stdin=slave_fd,
            stdout=slave_fd,
            stderr=slave_fd,
            close_fds=True,
        )
        os.close(slave_fd)
        self._drain(0.25)

    def _read_chunk(self, timeout: float) -> bytes:
        r, _, _ = select.select([self.master_fd], [], [], timeout)
        if not r:
            return b""
        try:
            return os.read(self.master_fd, 4096)
        except OSError as exc:
            if exc.errno == errno.EIO:
                return b""
            raise

    def _drain(self, window: float = 0.05) -> None:
        deadline = time.monotonic() + window
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            chunk = self._read_chunk(rem)
            if not chunk:
                break

    def execute(
        self,
        cmd: str,
        key: str,
        expect_substring: str,
        timeout: float = 10.0,
    ) -> Tuple[Optional[dict], bool, str]:
        self._drain(0.03)
        os.write(self.master_fd, (cmd + "\n").encode("utf-8"))

        buf = ""
        route_info: Optional[dict] = None
        op_ok = False
        err_msg = ""
        done = False
        deadline = time.monotonic() + timeout

        while not done:
            rem = deadline - time.monotonic()
            if rem <= 0:
                err_msg = err_msg or "timeout"
                break
            chunk = self._read_chunk(min(rem, 0.2))
            if not chunk:
                continue
            buf += chunk.decode("utf-8", errors="replace")
            while "\n" in buf:
                raw_line, buf = buf.split("\n", 1)
                line = ANSI_RE.sub("", raw_line).strip()
                if not line or line == cmd:
                    continue

                m = ROUTE_RE.search(line)
                if m and m.group(1) == key:
                    route_info = {
                        "elapsed_ms": parse_go_duration_ms(m.group(2)),
                        "rounds": int(m.group(3)),
                        "rpcs": int(m.group(4)),
                        "ring_steps": int(m.group(5)),
                        "route_ok": m.group(6) == "true",
                    }
                    continue

                if line.startswith("error:"):
                    err_msg = line[len("error:") :].strip()
                    done = True
                    break

                if expect_substring in line:
                    op_ok = True
                    done = True
                    break

        return route_info, op_ok, err_msg

    def close(self) -> None:
        try:
            self.proc.terminate()
            self.proc.wait(timeout=3)
        except Exception:
            self.proc.kill()
        try:
            os.close(self.master_fd)
        except OSError:
            pass


def compose(args: List[str], protocol: str) -> None:
    env = os.environ.copy()
    env["PROTOCOL"] = protocol
    subprocess.run(["docker", "compose", *args], env=env, check=True)


def create_sample_files(samples_dir: Path, count: int) -> List[Tuple[str, str]]:
    samples_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for i in range(count):
        name = f"_bench_{i:02d}.txt"
        payload = f"BENCH_PAYLOAD_{i:02d}_OK"
        (samples_dir / name).write_text(payload + "\n", encoding="utf-8")
        files.append((name, payload))
    return files


def cleanup_sample_files(samples_dir: Path, files: List[Tuple[str, str]]) -> None:
    for name, _ in files:
        p = samples_dir / name
        if p.exists():
            p.unlink()


def run_lookups(
    protocol: str,
    phase: str,
    clients: Dict[str, NodeClient],
    plan: List[Tuple[str, str, str]],
    timeout: float,
) -> List[Trial]:
    trials: List[Trial] = []
    for node, key, payload in plan:
        info, op_ok, err = clients[node].execute(
            f"Lookup {key}", key=key, expect_substring=payload, timeout=timeout
        )
        trials.append(
            Trial(
                protocol=protocol,
                phase=phase,
                op="Lookup",
                node=node,
                key=key,
                elapsed_ms=info["elapsed_ms"] if info else None,
                rounds=info["rounds"] if info else None,
                rpcs=info["rpcs"] if info else None,
                ring_steps=info["ring_steps"] if info else None,
                route_ok=info["route_ok"] if info else False,
                op_ok=op_ok,
                error=err,
            )
        )
    return trials


def run_protocol(
    protocol: str,
    files: List[Tuple[str, str]],
    kill_nodes: List[str],
    lookups_per_phase: int,
    stabilize_wait: float,
    recovery_wait: float,
    cmd_timeout: float,
    seed: int,
) -> List[Trial]:
    rng = random.Random(seed)
    trials: List[Trial] = []
    clients: Dict[str, NodeClient] = {}

    print(f"\n=== Running protocol: {protocol.upper()} ===")
    compose(["down", "--remove-orphans"], protocol)
    compose(["up", "-d", "--force-recreate", *SERVICES], protocol)

    print(f"Waiting {stabilize_wait:.0f}s for 8-node ring & routing tables to stabilize...")
    time.sleep(stabilize_wait)

    try:
        for svc in SERVICES:
            clients[svc] = NodeClient(svc)

        print(f"Phase 1/5: Storing {len(files)} files across 8 nodes...")
        for idx, (name, _) in enumerate(files):
            node = SERVICES[idx % len(SERVICES)]
            info, op_ok, err = clients[node].execute(
                f"StoreFile /samples/{name}",
                key=name,
                expect_substring=f"stored {name} at",
                timeout=cmd_timeout,
            )
            trials.append(
                Trial(
                    protocol=protocol,
                    phase="1_steady_store",
                    op="StoreFile",
                    node=node,
                    key=name,
                    elapsed_ms=info["elapsed_ms"] if info else None,
                    rounds=info["rounds"] if info else None,
                    rpcs=info["rpcs"] if info else None,
                    ring_steps=info["ring_steps"] if info else None,
                    route_ok=info["route_ok"] if info else False,
                    op_ok=op_ok,
                    error=err,
                )
            )

        time.sleep(3.0)

        print(f"Phase 2/5: Running {lookups_per_phase} steady-state lookups...")
        steady_plan = [
            (rng.choice(SERVICES), *rng.choice(files))
            for _ in range(lookups_per_phase)
        ]
        trials.extend(
            run_lookups(protocol, "2_steady_lookup", clients, steady_plan, cmd_timeout)
        )

        survivors = [s for s in SERVICES if s not in kill_nodes]
        print(f"Phase 3/5: Killing {kill_nodes} and running immediate churn lookups...")
        for svc in kill_nodes:
            clients.pop(svc).close()
        compose(["kill", *kill_nodes], protocol)

        churn_plan = [
            (rng.choice(survivors), *rng.choice(files))
            for _ in range(lookups_per_phase)
        ]
        trials.extend(
            run_lookups(protocol, "3_churn_immediate", clients, churn_plan, cmd_timeout)
        )

        print(f"Phase 4/5: Waiting {recovery_wait:.0f}s for recovery, then re-testing...")
        time.sleep(recovery_wait)
        recovered_plan = [
            (rng.choice(survivors), *rng.choice(files))
            for _ in range(lookups_per_phase)
        ]
        trials.extend(
            run_lookups(
                protocol, "4_churn_recovered", clients, recovered_plan, cmd_timeout
            )
        )

        print(f"Phase 5/5: Restarting {kill_nodes} and waiting {recovery_wait:.0f}s...")
        compose(["up", "-d", *kill_nodes], protocol)
        time.sleep(recovery_wait)
        for svc in kill_nodes:
            clients[svc] = NodeClient(svc)

        rejoin_plan = [
            (rng.choice(SERVICES), *rng.choice(files))
            for _ in range(lookups_per_phase)
        ]
        trials.extend(
            run_lookups(protocol, "5_rejoin_lookup", clients, rejoin_plan, cmd_timeout)
        )

    finally:
        for c in clients.values():
            c.close()
        compose(["down", "--remove-orphans"], protocol)

    return trials


def format_summary(trials: List[Trial]) -> str:
    phases = sorted({t.phase for t in trials})
    protocols = ["chord", "kademlia"]

    header = (
        f"{'Phase':<18} {'Proto':<9} {'N':>4} {'RouteOK':>8} {'DataOK':>8} "
        f"{'Mean ms':>8} {'p50 ms':>8} {'p95 ms':>8} "
        f"{'Rounds':>7} {'RPCs':>7} {'RingStp':>8}"
    )
    lines = ["=" * len(header), header, "-" * len(header)]

    for phase in phases:
        for proto in protocols:
            rows = [t for t in trials if t.phase == phase and t.protocol == proto]
            if not rows:
                continue
            n = len(rows)
            route_pct = 100.0 * sum(t.route_ok for t in rows) / n
            data_pct = 100.0 * sum(t.op_ok for t in rows) / n

            lat = [t.elapsed_ms for t in rows if t.elapsed_ms is not None]
            rnd = [t.rounds for t in rows if t.rounds is not None]
            rpc = [t.rpcs for t in rows if t.rpcs is not None]
            stp = [t.ring_steps for t in rows if t.ring_steps is not None]

            mean_ms = statistics.mean(lat) if lat else 0.0
            p50_ms = percentile(lat, 50) if lat else 0.0
            p95_ms = percentile(lat, 95) if lat else 0.0
            mean_rnd = statistics.mean(rnd) if rnd else 0.0
            mean_rpc = statistics.mean(rpc) if rpc else 0.0
            mean_stp = statistics.mean(stp) if stp else 0.0

            lines.append(
                f"{phase:<18} {proto:<9} {n:>4} {route_pct:>7.1f}% {data_pct:>7.1f}% "
                f"{mean_ms:>8.2f} {p50_ms:>8.2f} {p95_ms:>8.2f} "
                f"{mean_rnd:>7.2f} {mean_rpc:>7.2f} {mean_stp:>8.2f}"
            )
        lines.append("-" * len(header))

    return "\n".join(lines) + "\n"


def write_csv(path: Path, trials: List[Trial]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "protocol",
                "phase",
                "op",
                "node",
                "key",
                "elapsed_ms",
                "rounds",
                "rpcs",
                "ring_steps",
                "route_ok",
                "op_ok",
                "error",
            ]
        )
        for t in trials:
            w.writerow(
                [
                    t.protocol,
                    t.phase,
                    t.op,
                    t.node,
                    t.key,
                    f"{t.elapsed_ms:.4f}" if t.elapsed_ms is not None else "",
                    t.rounds if t.rounds is not None else "",
                    t.rpcs if t.rpcs is not None else "",
                    t.ring_steps if t.ring_steps is not None else "",
                    t.route_ok,
                    t.op_ok,
                    t.error,
                ]
            )


def read_csv(path: Path) -> List[Trial]:
    trials: List[Trial] = []
    with path.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            trials.append(
                Trial(
                    protocol=row["protocol"],
                    phase=row["phase"],
                    op=row["op"],
                    node=row["node"],
                    key=row["key"],
                    elapsed_ms=float(row["elapsed_ms"]) if row["elapsed_ms"] else None,
                    rounds=int(row["rounds"]) if row["rounds"] else None,
                    rpcs=int(row["rpcs"]) if row["rpcs"] else None,
                    ring_steps=int(row["ring_steps"]) if row["ring_steps"] else None,
                    route_ok=row["route_ok"] == "True",
                    op_ok=row["op_ok"] == "True",
                    error=row.get("error", ""),
                )
            )
    return trials


def main() -> None:
    ap = argparse.ArgumentParser(description="Benchmark Chord vs Kademlia.")
    ap.add_argument("--files", type=int, default=24, help="Number of files to store")
    ap.add_argument("--lookups", type=int, default=80, help="Lookups per phase")
    ap.add_argument(
        "--kill",
        nargs="+",
        default=["node3", "node6"],
        help="Nodes to kill during churn phase (max 3 for r=4)",
    )
    ap.add_argument(
        "--stabilize-wait",
        type=float,
        default=12.0,
        help="Seconds to wait after starting all 8 nodes",
    )
    ap.add_argument(
        "--recovery-wait",
        type=float,
        default=10.0,
        help="Seconds to wait for stabilization after kill/restart",
    )
    ap.add_argument(
        "--timeout", type=float, default=10.0, help="Per-command timeout (s)"
    )
    ap.add_argument("--seed", type=int, default=42, help="RNG seed for identical plans")
    ap.add_argument(
        "--out", default="benchmark_results.csv", help="Output CSV filename"
    )
    ap.add_argument(
        "--summary-out",
        default="benchmark_summary.txt",
        help="Output compressed summary table filename",
    )
    ap.add_argument(
        "--from-csv",
        default="",
        help="Generate summary file from an existing CSV without rerunning",
    )
    args = ap.parse_args()

    if args.from_csv:
        all_trials = read_csv(Path(args.from_csv))
    else:
        samples_dir = Path("samples")
        files = create_sample_files(samples_dir, args.files)
        all_trials = []
        try:
            print("Building image...")
            compose(["build"], "chord")
            for proto in ("chord", "kademlia"):
                all_trials.extend(
                    run_protocol(
                        protocol=proto,
                        files=files,
                        kill_nodes=args.kill,
                        lookups_per_phase=args.lookups,
                        stabilize_wait=args.stabilize_wait,
                        recovery_wait=args.recovery_wait,
                        cmd_timeout=args.timeout,
                        seed=args.seed,
                    )
                )
        finally:
            cleanup_sample_files(samples_dir, files)

        write_csv(Path(args.out), all_trials)

    summary_text = format_summary(all_trials)
    summary_path = Path(args.summary_out)
    summary_path.write_text(summary_text, encoding="utf-8")

    print("\n" + summary_text, end="")
    if not args.from_csv:
        print(f"Raw measurements saved to {args.out}")
    print(f"Compressed summary saved to {summary_path}")


if __name__ == "__main__":
    main()