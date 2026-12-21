#!/usr/bin/env python3
"""Collect a job snapshot and join downloaded snapshots to completed Actions jobs."""

import argparse
from collections import defaultdict
from datetime import datetime
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess


REGISTRY = "cargo-registry-v1-Linux"
RUNNERS = {
    "X64": ("ubuntu-24.04", "x86_64-unknown-linux-gnu"),
    "ARM64": ("ubuntu-24.04-arm", "aarch64-unknown-linux-gnu"),
}
# Actions exposes display names, not workflow job or step IDs, in the jobs response.
JOBS = {
    "quality_checks": ("quality checks (stable)", "Restore Cargo registry"),
    "test_build": ("Rust test builder", "Restore Rust test dependencies"),
    "registry": ("warm Cargo registry", "Restore Cargo registry"),
    "stable": ("warm stable compiler objects", "Restore Cargo registry"),
    "test-dependencies": ("warm Rust test dependencies", "Cache Rust test dependencies"),
    "release-dependencies": ("warm release dependencies ({})", "Cache Linux release dependencies"),
    "linux-artifacts": ("build {}", "Restore Linux release dependencies"),
    "optimized-artifacts": ("build optimized {}", "Restore Linux release dependencies"),
}
COMPILE = {
    "quality_checks": ("Lint all targets", "Check release CLIs", "Check Rust provider examples",
                       "Check guest host-interface bindings for Wasm",
                       "Check dekopon-telemetry without the exporter feature"),
    "stable": ("Warm stable lint objects", "Warm release CLI objects"),
    "test-dependencies": ("Warm stable test objects",),
    "release-dependencies": ("Warm release CLI dependencies",),
    "linux-artifacts": ("Build CLIs",),
    "optimized-artifacts": ("Build CLIs",),
}
SCCACHE_JOBS = {"quality_checks", "test_build", "stable", "test-dependencies"}
RESULTS = {"success", "failure", "cancelled", "skipped", "timed_out"}
IDENTITY = ("workflow", "event", "job", "runner", "arch", "target")


def result(value):
    return value if value in RESULTS else None


def number(value):
    if type(value) is int and 0 <= value < 2**63:
        return value
    return None


def counter(stats, key):
    field = stats.get(key)
    if isinstance(field, dict):
        counts = field.get("counts")
        if isinstance(counts, dict) and all(number(n) is not None for n in counts.values()):
            return sum(counts.values())
    return number(field)


def duration(value):
    if isinstance(value, dict):
        secs, nanos = number(value.get("secs")), number(value.get("nanos"))
        if secs is not None and nanos is not None and nanos < 10**9:
            return secs + nanos / 10**9
    return None


def compiler_cache(data):
    stats = data.get("stats") if isinstance(data, dict) else None
    if not isinstance(stats, dict):
        stats = {}
    counts = {name: counter(stats, source) for name, source in {
        "requests": "compile_requests", "hits": "cache_hits", "misses": "cache_misses",
        "non_cacheable": "requests_not_cacheable", "errors": "cache_errors",
        "read_errors": "cache_read_errors", "write_errors": "cache_write_errors",
        "timeouts": "cache_timeouts", "writes": "cache_writes",
    }.items()}
    hits, misses = counts["hits"], counts["misses"]
    rate = outcome = None
    if hits is not None and misses is not None and hits + misses:
        rate = hits / (hits + misses)
        outcome = "partial" if hits and misses else "exact" if hits else "cold"
    return dict(counts, hit_rate=rate, outcome=outcome,
                read_hit_sum_s=duration(stats.get("cache_read_hit_duration")),
                write_sum_s=duration(stats.get("cache_write_duration")))


def read_stats():
    try:
        output = subprocess.check_output(["sccache", "--show-stats", "--stats-format", "json"],
                                         stderr=subprocess.DEVNULL, timeout=5)
        return json.loads(output)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def registry_key(value):
    if re.fullmatch(REGISTRY + "-[0-9a-f]{64}", value or ""):
        return value
    return None


def archive(env, job, target):
    status = result(env.get("RESTORE_RESULT"))
    hit = env.get("CACHE_HIT")
    registry = job in {"registry", "quality_checks", "stable"}
    outcome = status
    if status == "success":
        if registry:
            outcome = {"true": "exact", "false": "partial", "": "cold"}.get(hit)
        else:
            outcome = "exact" if hit == "true" else "non-exact/unknown"
    if registry:
        kib = env.get("REGISTRY_KIB", "")
        size = int(kib) * 1024 if re.fullmatch("[0-9]{1,12}", kib) else None
        save = result(env.get("SAVE_RESULT"))
        if env.get("REGISTRY_ALLOWED") == "false" and save == "skipped":
            save = "skipped-oversize"
        return {"registry": dict(namespace=REGISTRY, outcome=outcome,
                                 primary_key=registry_key(env.get("PRIMARY_KEY")),
                                 matched_key=registry_key(env.get("MATCHED_KEY")) if outcome in {"exact", "partial"} else None,
                                 directory_bytes=size, save=save)}
    if job in {"test_build", "test-dependencies"}:
        namespace = "workspace-tests-v1"
    else:
        namespace = "linux-release-v1-" + target
        if job == "optimized-artifacts":
            namespace += "-wasmtime-optimization"
    return {"dependencies": dict(namespace=namespace, outcome=outcome)}


def event_class(env):
    event = env["GITHUB_EVENT_NAME"]
    if event in {"pull_request", "merge_group"}:
        return event
    if env["GITHUB_REF"] == "refs/heads/main":
        return "main"
    if event == "push" and env["GITHUB_REF"].startswith("refs/tags/"):
        return "tag"
    return "other"


def phase(value):
    return float(value) if re.fullmatch(r"[0-9]{1,6}([.][0-9]{1,6})?", value or "") else None


def snapshot(env, stats):
    job, arch = env["GITHUB_JOB"], env["RUNNER_ARCH"]
    runner, target = RUNNERS[arch]
    if job not in JOBS or env.get("CACHE_TARGET", target) != target:
        raise ValueError("unexpected job or target")
    head = env.get("PR_HEAD") or env["GITHUB_SHA"]
    if not all(re.fullmatch("[0-9a-f]{40}", sha) for sha in (env["GITHUB_SHA"], head)):
        raise ValueError("unexpected commit")
    workflow = env["GITHUB_WORKFLOW"]
    if workflow not in {"CI", "Cargo cache warm", "Release"}:
        raise ValueError("unexpected workflow")
    caches = archive(env, job, target)
    if job in SCCACHE_JOBS:
        if env["SCCACHE_GHA_VERSION"] != "dekopon-v1":
            raise ValueError("unexpected compiler cache namespace")
        caches["sccache"] = dict(namespace=env["SCCACHE_GHA_VERSION"], **compiler_cache(stats))
    for cache in caches.values():
        cache.update(restore_s=None, save_s=None, post_s=None, restore_bytes=None, save_bytes=None)
    return dict(version=1, workflow=workflow, event=event_class(env), commit=env["GITHUB_SHA"], head=head,
                run=int(env["GITHUB_RUN_ID"]), attempt=int(env["GITHUB_RUN_ATTEMPT"]), job=job,
                runner=runner, arch=arch, target=target, work_result=result(env["WORK_RESULT"]),
                conclusion=None, started_at=None, finished_at=None, queue_s=None, run_s=None,
                compile_s=phase(env.get("COMPILE_SECONDS")),
                gateway_s=phase(env.get("GATEWAY_SECONDS")), doctest_s=None, provider_checks_s=None,
                caches=caches)


def record(env):
    data = snapshot(env, read_stats() if env["GITHUB_JOB"] in SCCACHE_JOBS else None)
    payload = json.dumps(data, allow_nan=False)
    if len(payload) > 4096:
        raise ValueError("cache snapshot exceeds 4 KiB")
    with (Path(env["RUNNER_TEMP"]) / "rust-cache.json").open("x") as artifact:
        print(payload, file=artifact)
    with open(env["GITHUB_OUTPUT"], "a") as output:
        print("ready=true", file=output)
    with open(env["GITHUB_STEP_SUMMARY"], "a") as summary:
        print(f"### Rust caches · {data['job']} · {data['target']} · {data['work_result']}", file=summary)
        for kind, cache in data["caches"].items():
            fields = ", ".join(f"{key}={value if value is not None else 'unavailable'}"
                               for key, value in cache.items()
                               if key not in {"primary_key", "matched_key"} and
                               (value is not None or key in {"outcome", "hit_rate"}))
            print(f"- {kind} · {fields}", file=summary)
        print("\nMissing values are unavailable. Job and post-step timings require the completed jobs response.",
              file=summary)


def elapsed(row, start="started_at", end="completed_at"):
    if not row or row.get("conclusion") == "skipped" or not row.get(start) or not row.get(end):
        return None
    seconds = (datetime.fromisoformat(row[end]) - datetime.fromisoformat(row[start])).total_seconds()
    return seconds if seconds >= 0 else None


def total(values):
    values = list(values)
    return sum(values) if values and None not in values else None


def complete(data, jobs):
    if data["version"] != 1:
        raise ValueError("unknown cache evidence version")
    name, restore = JOBS[data["job"]]
    matches = [job for job in jobs
               if job.get("run_id") == data["run"] and job.get("run_attempt") == data["attempt"]
               and job.get("name") == name.format(data["target"])
               and job.get("head_sha") in {data["commit"], data["head"]}
               and data["runner"] in (job.get("labels") or []) and job.get("status") == "completed"]
    if len(matches) != 1:
        return
    job = matches[0]
    data.update(conclusion=result(job.get("conclusion")), queue_s=elapsed(job, "created_at", "started_at"),
                run_s=elapsed(job), started_at=job.get("started_at"), finished_at=job.get("completed_at"))
    steps = {step["name"]: step for step in job.get("steps") or []}
    if data["job"] in COMPILE:
        data["compile_s"] = total(elapsed(steps.get(key)) for key in COMPILE[data["job"]])
    data["doctest_s"] = elapsed(steps.get("Test documentation"))
    data["provider_checks_s"] = elapsed(steps.get("Format, lint, and test Rust provider examples"))
    for kind, cache in data["caches"].items():
        step = "Configure compiler cache" if kind == "sccache" else restore
        cache["post_s"] = elapsed(steps.get("Post " + step))
        if kind != "sccache":
            cache["restore_s"] = elapsed(steps.get(step))
            if step in steps and steps[step].get("conclusion") != "success":
                cache["outcome"] = result(steps[step].get("conclusion"))
        if kind == "registry":
            cache["save_s"] = elapsed(steps.get("Save Cargo registry"))


def distribution(values):
    sample = sorted(value for value in values if value is not None)
    n = len(sample)
    return dict(n=n, p50=median(sample) if n else None,
                range=[sample[0], sample[-1]] if n else None,
                p95=sample[math.ceil(.95 * n) - 1] if n >= 20 else None)


def cohorts(records):
    groups = defaultdict(list)
    for row in records:
        for kind, cache in row["caches"].items():
            key = tuple(row[k] for k in IDENTITY) + (kind, cache["namespace"], cache["outcome"],
                                                    row["work_result"], row["conclusion"])
            groups[key].append(row)
    for key, rows in groups.items():
        group = dict(zip((*IDENTITY, "kind", "namespace", "outcome", "work_result", "conclusion"), key))
        for metric in ("run_s", "queue_s", "compile_s", "gateway_s", "doctest_s", "provider_checks_s"):
            group[metric] = distribution(row[metric] for row in rows)
        for metric in ("restore_s", "save_s", "post_s", "hit_rate"):
            group[metric] = distribution(row["caches"][group["kind"]].get(metric) for row in rows)
        yield dict(group, n=len(rows))


def controls(row, focus):
    key = [row[k] for k in (*IDENTITY, "commit")]
    for kind, cache in sorted(row["caches"].items()):
        outcome = cache["outcome"]
        if outcome not in {"exact", "partial", "cold"}:
            return None
        key.extend((kind, cache["namespace"]))
        if kind == "sccache":
            if any(cache[k] != 0 for k in ("errors", "read_errors", "write_errors", "timeouts")):
                return None
            if cache["requests"] is None or cache["non_cacheable"] is None:
                return None
            key.extend((cache["requests"], cache["non_cacheable"], cache["hits"] + cache["misses"]))
            if kind != focus:
                key.append(cache["hits"])
        if kind == "registry":
            if not cache["primary_key"] or (outcome == "partial" and not cache["matched_key"]):
                return None
            key.append(cache["primary_key"])
            if kind != focus:
                key.append(cache["matched_key"])
        if kind != focus:
            key.append(outcome)
    return tuple(key)


WRITERS = {"registry": {"registry"}, "sccache": {"stable", "test-dependencies"},
           "dependencies": {"test-dependencies", "release-dependencies"}}


def minutes(rows, metric="run_s", kind=None):
    seconds = total((row["caches"][kind] if kind else row)[metric] for row in rows)
    return seconds / 60 if seconds is not None else None


def successful(row):
    return row["work_result"] == row["conclusion"] == "success" and row["run_s"] is not None


def prior_writer(kind, row, writer):
    cache = row["caches"][kind]
    if not successful(writer) or not successful(row) or cache["outcome"] not in {"exact", "partial"}:
        return False
    if datetime.fromisoformat(writer["finished_at"]) > datetime.fromisoformat(row["started_at"]):
        return False
    saved = writer["caches"][kind]
    if kind == "registry":
        return (saved["save"] == "success" and
                saved["primary_key"] == (cache["matched_key"] or cache["primary_key"]))
    if kind == "sccache":
        return bool(saved["writes"])
    return saved["post_s"] is not None and saved["outcome"] != "exact"


def estimate(kind, consumers, writers, reads_after_warming):
    cold, warm = [], []
    balance = defaultdict(int)
    if not reads_after_warming or not all(map(successful, consumers + writers)):
        return None
    for row in consumers:
        key = controls(row, kind)
        if key is None:
            return None
        cache = row["caches"][kind]
        if cache["outcome"] == "cold":
            balance[key] += 1
            cold.append(row)
            continue
        balance[key] -= 1
        warm.append(row)
    if any(balance.values()) or len(warm) != reads_after_warming:
        return None

    def delta(metric, cache=None):
        before, after = minutes(cold, metric, cache), minutes(warm, metric, cache)
        return before - after if None not in (before, after) else None

    # Runnable time already includes restores, saves, post steps and inline compiler transfers.
    return dict(pairs=len(cold), cold_minutes=minutes(cold), warm_minutes=minutes(warm),
                compile_minutes_saved=delta("compile_s"), restore_minutes_saved=delta("restore_s", kind),
                net_runner_minutes=delta("run_s") - minutes(writers))


def comparisons(records):
    windows = defaultdict(lambda: ([], []))
    for row in records:
        for kind, cache in row["caches"].items():
            key = (kind, cache["namespace"], row["runner"], row["arch"], row["target"])
            consumers, writers = windows[key]
            if row["event"] == "main" and row["job"] in WRITERS[kind]:
                writers.append(row)
            elif row["event"] in {"pull_request", "merge_group", "tag"}:
                consumers.append(row)
    for key, (consumers, writers) in windows.items():
        if consumers:
            window = dict(zip(("kind", "namespace", "runner", "arch", "target"), key))
            reads = sum(any(prior_writer(key[0], row, writer) for writer in writers) for row in consumers)
            amounts = estimate(key[0], consumers, writers, reads)
            yield dict(window, warmers=len(writers), warmer_minutes=minutes(writers), reads_after_warming=reads,
                       **(amounts or {"net_runner_minutes": None}))


def report(records, jobs):
    seen = set()
    for row in records:
        key = tuple(row[k] for k in ("run", "attempt", "job", "target"))
        if key in seen:
            raise ValueError("duplicate job attempt")
        seen.add(key)
        complete(row, jobs)
    return dict(version=1, attempts=records, cohorts=list(cohorts(records)),
                runner_minutes=minutes(records), comparisons=list(comparisons(records)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    commands.add_parser("record", help="write one runner snapshot and step summary")
    reader = commands.add_parser("report", description=(
        "Supply one complete workload window, including its main warmers. Use equal numbers "
        "of cold and warm consumers per commit, job, event and configuration. Net minutes "
        "compare elapsed runner time, charging matching writers once. Null means unavailable."))
    reader.add_argument("records", type=Path, nargs="+", help="downloaded rust-cache.json files")
    reader.add_argument("--jobs", type=Path, nargs="+", required=True,
                        help="Actions runs/{run_id}/attempts/{attempt}/jobs JSON pages")
    args = parser.parse_args()
    if args.command == "record":
        record(os.environ)
    else:
        records = [json.loads(path.read_text()) for path in args.records]
        jobs = [job for path in args.jobs for job in json.loads(path.read_text())["jobs"]]
        print(json.dumps(report(records, jobs), allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
