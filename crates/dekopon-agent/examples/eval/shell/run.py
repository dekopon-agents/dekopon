#!/usr/bin/env python3
"""Run the fixed shell workloads against a local broker and synthetic services."""

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager, ExitStack
import ctypes
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import select
import signal
import statistics
import subprocess
import sys
import tempfile
import time

import fixtures

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[4]
TARGET = REPO / "target"
BROKER = TARGET / "release/dekopon-brokerd"
WORKER = TARGET / "release/examples/shell_bench"


def prepare():
    manifest = (HERE / "providers.yaml").read_bytes()
    cache = TARGET / "shell-bench" / hashlib.sha256(manifest).hexdigest()
    lock = cache / "providers.lock.yaml"
    build = ["cargo", "build", "--locked", "--release"]
    if lock.exists():
        build.append("--offline")
    subprocess.run([*build, "-p", "dekopon-brokerd"], cwd=REPO, check=True)
    subprocess.run([*build, "-p", "dekopon-agent", "--example", "shell_bench"], cwd=REPO, check=True)
    cache.mkdir(parents=True, exist_ok=True)
    provider = [BROKER, "provider", "--lock-file", lock, "--store", cache / "store"]
    if not lock.exists():
        source = cache / "providers.yaml"
        source.write_bytes(manifest)
        subprocess.run([*provider, "--provider-set", source, "sync"], check=True)
    subprocess.run([*provider, "precompile"], check=True)
    return cache


@contextmanager
def child(command, **kwargs):
    with subprocess.Popen(command, start_new_session=True, **kwargs) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()


def tail(path):
    with path.open("rb") as log:
        log.seek(max(0, path.stat().st_size - 3000))
        return log.read().decode(errors="replace")


@contextmanager
def broker(root):
    path = root / "broker.log"
    command = [BROKER, "--worker-threads", "2", "--cpu-threads", "2", "--blocking-threads", "16",
               "--config", root / "broker.yaml"]
    with path.open("wb") as output, child(
        command, stdout=output, stderr=subprocess.STDOUT, env={"RUST_LOG": "info"}
    ) as proc:
        deadline = time.monotonic() + 60
        while not (root / "s").is_socket():
            if proc.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"broker did not start: {tail(path)}")
            time.sleep(0.05)
        yield proc
        if proc.poll() is not None:
            raise RuntimeError(f"broker exited {proc.returncode}: {tail(path)}")
        proc.terminate()
        if proc.wait(timeout=10):
            raise RuntimeError(f"broker shutdown failed: {tail(path)}")


def cpu_ms(pid):
    if sys.platform == "darwin":
        # Darwin rusage_info_v0 starts with a 16-byte UUID, then user and system Mach ticks.
        lib = ctypes.CDLL(None, use_errno=True)
        usage = (ctypes.c_uint64 * 12)()
        if lib.proc_pid_rusage(pid, 0, usage) != 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code))
        base = (ctypes.c_uint32 * 2)()
        if lib.mach_timebase_info(base) != 0:
            raise RuntimeError("mach_timebase_info failed")
        return (usage[2] + usage[3]) * base[0] / base[1] / 1_000_000
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) * 1000 / os.sysconf("SC_CLK_TCK")


def run_round(workers, task):
    for worker in workers:
        worker.stdin.write(f"{task}\n")
        worker.stdin.flush()
    for worker in workers:
        if not select.select([worker.stdout], [], [], 90)[0]:
            raise RuntimeError(f"{task.stem}: timed out waiting for shell")
        line = worker.stdout.readline()
        if not line:
            raise RuntimeError(f"{task.stem}: worker exited {worker.wait(timeout=5)}")
        yield json.loads(line)


def stores(log, traces):
    records = defaultdict(list)
    for line in log:
        if not line.startswith(b"{"):
            continue
        row = json.loads(line)
        if row.get("message") == "memory.store" and row.get("trace_id") in traces:
            readings = row if "capability" in row else row["span"]
            records[row["trace_id"]].append(
                (row["provider"], readings["fuel.consumed"], row["memory.peak.bytes"])
            )
    return records


def correct(task, sample, expected):
    if sample["exit"] or sample["truncated"]:
        return False
    output = sample["output"]
    if task == "12-gh-help":
        return expected in output.splitlines()
    if isinstance(expected, str):
        return expected == output
    try:
        value = json.loads(output)
        if task == "10-database-read":
            return [result["rows"] for result in value["results"]] == [expected]
        return value == expected
    except (ValueError, KeyError, TypeError):
        return False


def usage(records, name, traces):
    expected, _ = fixtures.TASKS[name]
    totals = Counter()
    peaks = Counter()
    for trace in traces:
        rows = records[trace]
        seen = Counter(provider for provider, _, _ in rows)
        if seen != expected:
            raise RuntimeError(f"{name}: expected provider stores {expected}, got {dict(seen)}")
        for provider, fuel, memory in rows:
            totals[provider] += fuel
            peaks[provider] = max(peaks[provider], memory)
    return {name: (totals[name] / len(traces), peaks[name]) for name in sorted(totals)}


def spread(times):
    times = sorted(times)
    p90 = times[math.ceil(0.9 * len(times)) - 1]
    return (f"min={times[0]:.2f} p50={statistics.median(times):.2f} "
            f"p90={p90:.2f} max={times[-1]:.2f}")


@dataclass
class Measurement:
    wall: list
    cpu: list
    traces: list
    seconds: float


def measure(name, rounds, workers, pid):
    task = HERE / "tasks" / f"{name}.sh"
    _, expected = fixtures.TASKS[name]
    result = Measurement([], [], [], 0.0)
    failed = 0
    for index in range(rounds + 1):
        before = cpu_ms(pid)
        start = time.monotonic()
        samples = list(run_round(workers, task))
        seconds = time.monotonic() - start
        elapsed = cpu_ms(pid) - before
        if index:
            result.seconds += seconds
            result.cpu.append(elapsed / len(workers))
        for sample in samples:
            if not correct(name, sample, expected):
                if not failed:
                    print(f"{name} FAILED round={index} exit={sample['exit']} "
                          f"truncated={sample['truncated']} expected={str(expected)[:200]!r} "
                          f"got={sample['output'][:200]!r}", flush=True)
                failed += 1
            if index:
                result.wall.append(sample["wall_ms"])
                result.traces.append(sample["trace"])
    if failed:
        print(f"{name} failed={failed} including warmup", flush=True)
        return None
    return result


def benchmark(args, cache, root):
    results = {}
    with ExitStack() as stack:
        server = stack.enter_context(fixtures.services(root, args.delay_ms))
        fixtures.configure(root, cache, server.server_port)
        proc = stack.enter_context(broker(root))
        workers = [stack.enter_context(child([WORKER, root / "s"], stdin=subprocess.PIPE,
                                             stdout=subprocess.PIPE, text=True, env={}))
                   for _ in range(args.workers)]
        seed, = run_round(workers[:1], HERE / "seed.sh")
        if seed["exit"] or seed["truncated"]:
            raise RuntimeError(f"database seed failed with exit={seed['exit']} "
                               f"truncated={seed['truncated']}: {seed['output'][-300:]}")
        for name in fixtures.TASKS:
            if not args.tasks or name[:2] in args.tasks:
                results[name] = measure(name, args.rounds, workers, proc.pid)
                if server.misses:
                    raise RuntimeError(", ".join(server.misses))

    # Console records can arrive after their script finishes, so join by trace after broker shutdown.
    traces = {trace for result in results.values() if result for trace in result.traces}
    with (root / "broker.log").open("rb") as log:
        records = stores(log, traces)
    for name, result in results.items():
        if result is None:
            continue
        metrics = usage(records, name, result.traces)
        n = len(result.wall)
        print(f"{name} n={n} failed=0 scripts/s={n / result.seconds:.2f} wall_ms {spread(result.wall)}")
        print(f"  broker_cpu_ms/script mean={statistics.mean(result.cpu):.2f} {spread(result.cpu)}")
        for provider, (fuel, peak) in metrics.items():
            print(f"  {provider} fuel/script={fuel:.1f} peak_bytes={peak}")
    return int(None in results.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=10, help="measured rounds per task")
    parser.add_argument("--workers", type=int, default=1, help="parallel shell sessions per round")
    parser.add_argument("--delay-ms", type=int, default=0, help="delay per local HTTPS request")
    parser.add_argument("tasks", nargs="*", help="two-digit task numbers (default: all)")
    args = parser.parse_args()
    problems = []
    if args.rounds < 1:
        problems.append("--rounds must be positive")
    if not 1 <= args.workers <= 32:
        problems.append("--workers must be between 1 and 32")
    if args.delay_ms < 0:
        problems.append("--delay-ms must be nonnegative")
    unknown = set(args.tasks) - {name[:2] for name in fixtures.TASKS}
    if unknown:
        problems.append(f"unknown tasks: {', '.join(sorted(unknown))}")
    if problems:
        parser.error(", ".join(problems))
    os.umask(0o077)
    cache = prepare()
    print(f"workers={args.workers} rounds={args.rounds} delay_ms={args.delay_ms}", flush=True)
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        return benchmark(args, cache, Path(directory).resolve())


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit("shell benchmark interrupted")
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError, KeyError) as error:
        sys.exit(f"shell benchmark failed: {error}")
