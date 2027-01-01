"""Summarize selected CI jobs and compare test time with the tested merge's first parent."""
import hashlib
import html
import json
import os
from datetime import datetime, timezone
from pathlib import Path


SHARDS = ("shard-0", "shard-1", "shard-2")
GROUPS = ("gateway", "integration-0", "integration-1")
ARM = ("host-and-broker", "dekopon-brokerd")
OPTIMIZED = "Wasmtime optimization / Wasmtime optimization (ubuntu-24.04-arm, "
NAMES = {
    "quality": "quality (stable)",
    "changes": "classify CI changes", "lint": "format and lint", "release_check": "check release CLIs",
    "examples": "provider examples",
    "builder": "Rust test builder", "test": "test (Rust)", "arm": "broker-host components (Linux ARM64)",
    "package": "package crates", "cli": "CLI smoke tests",
    "deny": "dependency policy", "otel": "OTLP OpenObserve smoke test",
    **{key: f"Rust tests ({key})" for key in GROUPS},
    **{key: f"Rust test shard ({key[-1]})" for key in SHARDS},
    **{key: OPTIMIZED + key + ")" for key in ARM},
}
AUX = {"examples": "package", "arm": "arm", "dekopon-broker": "host-and-broker",
       "dekopon-broker-host": "host-and-broker",
       **{f"dekopon-brokerd-{part}": "dekopon-brokerd" for part in ("units", "integration", "docs")}}
PR_JOBS = {**AUX, "docs": "gateway"}
UNMATCHED = {key for key, job in AUX.items() if job in ARM}


def unique(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate key {key}")
        result[key] = value
    return result


def read(path):
    if path.stat().st_size > 8 * 1024 * 1024:
        raise ValueError(f"{path.name} exceeds 8 MiB")
    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def seconds(value):
    return type(value) in (float, int) and 0 <= value <= 3600


def graph(event, flags):
    jobs = {"changes": (), "lint": (), "release_check": ()}
    if event == "merge_group":
        jobs["quality"] = tuple(jobs)
        return jobs
    rust, build, chart, otel = (flags.get("run_" + key) != "false"
                                for key in ("rust", "build", "chart", "otel"))
    groups, optimized = (GROUPS, ARM) if event == "pull_request" else ((), ())
    if rust:
        jobs.update({key: ("changes",) for key in ("builder", "arm", *groups, *optimized)})
        jobs.update({key: ("builder",) for key in SHARDS})
        jobs["test"] = (*groups, *SHARDS)
    if rust or build or chart:
        jobs["package"] = ("changes",)
    if rust or chart:
        jobs["cli"] = ("changes",)
    if build:
        jobs["deny"] = ("changes", "arm")
    if otel:
        jobs["otel"] = ("changes",)
    jobs["quality"] = ("changes", "lint", "release_check", "package", "test", "arm", *optimized, "cli")
    return jobs


def longest(jobs, times):
    paths = {}
    for key, parents in jobs.items():
        cost, path = max((paths[parent] for parent in parents if parent in jobs), default=(0, []))
        paths[key] = cost + times[key], path + [key]
    return max(paths.values())


def stamp(value):
    return datetime.fromisoformat(value).timestamp()


def execution(jobs, records, run):
    by_name = unique((r["name"], r) for r in records if r["conclusion"] != "skipped")
    times = {}
    attempts = {}
    finishes = {}
    for key in jobs:
        name = NAMES[key]
        row = by_name.get(name)
        if not row or not row["started_at"] or not row["completed_at"]:
            raise ValueError(f"missing job timing for {name}")
        runner = "ubuntu-24.04-arm" if key in (*ARM, "arm") else "ubuntu-24.04"
        if (row["run_id"] != run["id"] or row["head_sha"] != run["head_sha"]
                or runner not in row["labels"] or not 1 <= row["run_attempt"] <= run["run_attempt"]):
            raise ValueError(f"wrong run, attempt or runner for {name}")
        attempts[key] = row["run_attempt"]
        finishes[key] = stamp(row["completed_at"])
        times[key] = finishes[key] - stamp(row["started_at"])
        if times[key] < 0:
            raise ValueError(f"negative execution time for {name}")
    return times, attempts, finishes


def joined_jobs(times, finishes):
    keys = [key for key in ("package", "cli", "gateway", "host-and-broker") if key in times]
    if not keys:
        return
    if "test" in times:
        keys.append(max(SHARDS, key=finishes.get))
    lines = ["Job | Duration | Finish (UTC)", "--- | ---: | ---"]
    for key in keys:
        end = datetime.fromtimestamp(finishes[key], timezone.utc)
        lines.append(f"{NAMES[key]} | {times[key]:g}s | {end:%Y-%m-%d %H:%M:%S}")
    summary("\n".join(lines))


def service(run, records, now):
    start = stamp(run["created_at"])
    current = [stamp(r["started_at"]) for r in records if r["run_attempt"] == run["run_attempt"]
               and r["started_at"] and r["conclusion"] != "skipped"]
    dispatch = stamp(run["run_started_at"]) if run["run_attempt"] > 1 else start
    wait = f"{min(current) - dispatch:.0f}s" if current else "unavailable"
    return (f"Elapsed {now - start:.0f}s through this check (goal 300s) · dispatch wait {wait} "
            f"· attempt {run['run_attempt']}")


def load_groups(directory, expected, optional=()):
    groups = {}
    paths = sorted(directory.glob("*.json"))
    if len(paths) > len(expected):
        raise ValueError("too many test timing files")
    for path in paths:
        artifact = read(path)
        if not isinstance(artifact, dict):
            raise ValueError(f"invalid test timing file {path.name}")
        for key, row in artifact.items():
            if key in groups:
                raise ValueError(f"duplicate timing group {key}")
            groups[key] = row
    difference = (groups.keys() ^ set(expected)) - set(optional)
    if difference:
        raise ValueError(f"missing or unexpected timing groups: {', '.join(sorted(difference))}")
    return groups


def target_prefix(key):
    return key + ":" if key in AUX else "doc:" if key == "docs" else ""


def measurements(groups, run, revision, attempts):
    cases = {}
    for key, row in groups.items():
        fields = {"identity", "venue", "selection", "lock", "event", "head", "cases", "roster"}
        if not isinstance(row, dict):
            raise ValueError(f"invalid timing record for {key}")
        if row.keys() != fields:
            raise ValueError(f"unknown or missing timing fields for {key}: {sorted(row.keys() ^ fields)}")
        job = PR_JOBS.get(key, key)
        if run["event"] == "push" and key == "docs":
            job = "builder"
        ident = row["identity"]
        if set(ident) != {"revision", "run_id", "run_attempt"}:
            raise ValueError(f"unknown or missing identity fields for {key}")
        if (ident["revision"] != revision or ident["run_id"] != str(run["id"])
                or ident["run_attempt"] != str(attempts[job]) or row["event"] != run["event"]
                or row["head"] != run["head_sha"]):
            raise ValueError(f"stale revision, inputs or attempt for {key}")
        venue = row["venue"]
        if set(venue) != {"rustc", "os", "arch", "cpus", "threads"}:
            raise ValueError(f"unknown or missing venue fields for {key}")
        if (not venue["rustc"] or venue["os"] != "Linux" or not row["selection"] or not row["lock"]
                or type(venue["cpus"]) is not int or venue["cpus"] < 1 or int(venue["threads"] or 1) < 1
                or venue["arch"] != ("aarch64" if job in (*ARM, "arm") else "x86_64")):
            raise ValueError(f"missing or wrong timing inputs for {key}")
        if key not in AUX:
            reference = groups.get("gateway", groups.get("builder"))
            fields = ("venue", "lock") if key == "docs" else ("venue", "lock", "selection")
            if any(row[field] != reference[field] for field in fields):
                raise ValueError(f"inconsistent workspace inputs for {key}")
        prefix = target_prefix(key)
        roster = []
        active = 0
        if not isinstance(row["cases"], dict):
            raise ValueError(f"invalid cases for {key}")
        for target, rows in row["cases"].items():
            if not target or len(target) > 1024 or not isinstance(rows, dict):
                raise ValueError(f"invalid target for {key}")
            for name, value in rows.items():
                if not name or len(name) > 1024:
                    raise ValueError(f"invalid test name for {key}")
                case = prefix + target + "::" + name
                roster.append((target, name, value is None))
                if value is not None:
                    if case in cases or not seconds(value):
                        raise ValueError(f"duplicate or invalid timing for {case}")
                    active += 1
                    cases[case] = (value, job)
        digest = hashlib.sha256(json.dumps(sorted(roster)).encode()).hexdigest()
        if digest != row["roster"] or not row["cases"] or (not active and key != "dekopon-brokerd-docs"):
            raise ValueError(f"missing or changed test roster for {key}")
    return cases


def display_name(key):
    return html.escape(" ".join(key.split())[:180])


def comparison(jobs, times, cases, previous, groups):
    added = cases.keys() - previous.keys()
    removed = previous.keys() - cases.keys()
    shared = cases.keys() & previous.keys()
    plus = sum(cases[k][0] for k in sorted(added))
    minus = sum(previous[k][0] for k in sorted(removed))
    changes = {k: cases[k][0] - previous[k][0] for k in sorted(shared)}
    workers = {PR_JOBS.get(key, key): int(row["venue"]["threads"] or row["venue"]["cpus"])
               for key, row in groups.items()}
    estimate = times.copy()
    for k in sorted(cases):
        value, job = cases[k]
        estimate[job] -= changes.get(k, value) / workers[job]
    targets = {}
    for key, row in groups.items():
        for target in row["cases"]:
            targets.setdefault(target_prefix(key) + target, set()).add(PR_JOBS.get(key, key))
    for k in sorted(removed):
        value, job = previous[k]
        target = k.split("::", 1)[0]
        if job in SHARDS and target not in targets:
            wall = "unavailable because a removed target has no PR job"
            break
        candidates = targets.get(target, {"gateway" if job == "builder" else job})
        if len(candidates) > 1:
            wall = "unavailable because a removed test's target is split across jobs"
            break
        job, = candidates
        estimate[job] += value / workers[job]
    else:
        delta = longest(jobs, times)[0] - longest(jobs, estimate)[0]
        wall = f"{delta:+.2f}s from tests alone (case deltas divided by job workers, build times held fixed)"
    deltas = {key: cases[key][0] for key in added}
    deltas.update({key: -previous[key][0] for key in removed})
    deltas.update(changes)
    largest = sorted((k for k in deltas if deltas[k]), key=lambda k: (-abs(deltas[k]), k))[:6]
    detail = "".join(f"\n    {deltas[key]:+.2f}s {'added' if key in added else 'removed' if key in removed else 'shared'} "
                     f"{display_name(key)}" for key in largest)
    return (f"Added {len(added)} (+{plus:.2f}s), removed {len(removed)} (-{minus:.2f}s), "
            f"changed time across {len(shared)} shared tests ({sum(changes.values()):+.2f}s). "
            f"Estimated wall change {wall}.\n{detail}")


def jobs_for(run, snapshot):
    jobs = {}
    latest = run["run_attempt"]
    for attempt in range(latest, max(latest - 4, 0), -1):
        result = read(snapshot / f"jobs-{attempt}.json")
        if result["total_count"] != len(result["jobs"]) or result["total_count"] > 100:
            raise ValueError("more than 100 jobs or incomplete job response")
        rows = unique((r["name"], r) for r in result["jobs"] if r["conclusion"] != "skipped")
        for key, row in rows.items():
            # Actions copies reused jobs into a new attempt with their original start time and a new creation time.
            if row["started_at"] and stamp(row["started_at"]) < stamp(row["created_at"]):
                continue
            jobs.setdefault(key, row)
    return list(jobs.values())


def history(base, groups, folder):
    if not base:
        raise ValueError("could not identify the tested merge's first parent")
    path = folder / "run.json"
    if not path.is_file() or not path.stat().st_size:
        raise ValueError("no successful main measurements for this base")
    run = read(path)
    if (run["head_sha"] != base or run["event"] != "push" or run["head_branch"] != "main"
            or run["conclusion"] != "success"):
        raise ValueError("expected a successful main push at the tested base")
    if not (folder / "timing-workspace").is_dir():
        raise ValueError(f"no workspace timings for main run {run['id']}")
    old = load_groups(folder / "timing-workspace", ("builder", "docs", *SHARDS))
    for key in ("arm", "examples"):
        old.update(load_groups(folder / ("timing-" + key), (key,)))
    records = jobs_for(run, folder)
    examples = "examples" if any(r["name"] == NAMES["examples"] for r in records) else "package"
    _, attempts, _ = execution(("builder", *SHARDS, "arm", examples), records, run)
    attempts["package"] = attempts[examples]
    previous = measurements(old, run, base, attempts)
    for key, row in old.items():
        current = groups[key if key in AUX or key == "docs" else "gateway"]
        if any(row[field] != current[field] for field in ("venue", "selection", "lock")):
            raise ValueError(f"incompatible base runner, toolchain, selection or lock for {key}")
    return previous


def summary(text):
    print(text)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        print(text, end="\n\n", file=stream)


GAPS = "Added, removed, changed and estimated wall time unavailable."
DATA_ERRORS = (ValueError, KeyError, TypeError, OSError, OverflowError, RecursionError)


def gap(label, error):
    detail = html.escape(" ".join(str(error).split())[:300])
    summary(f"{label} unavailable. {GAPS}\n\n    {detail}")


def main():
    event = os.environ["GITHUB_EVENT_NAME"]
    base = os.environ["SOURCE_BASE"]
    revision = os.environ["GITHUB_SHA"]
    snapshot = Path(os.environ["RUNNER_TEMP"])
    run = read(snapshot / "run.json")
    if (run["event"] != event or str(run["id"]) != os.environ["GITHUB_RUN_ID"]
            or str(run["run_attempt"]) != os.environ["GITHUB_RUN_ATTEMPT"]
            or run["head_sha"] != os.environ["SOURCE_HEAD"]):
        raise ValueError("wrong workflow revision or attempt")
    jobs = graph(event, json.loads(os.environ["FLAGS"]))
    heading = f"### {event} · tested {revision[:12]}"
    if event == "pull_request":
        heading += f" · base {base[:12] or 'unavailable'}"
    summary(heading)
    try:
        records = jobs_for(run, snapshot)
    except DATA_ERRORS as error:
        summary(service(run, [], datetime.now(timezone.utc).timestamp()))
        gap("Longest execution path and test timings", error)
        return
    summary(service(run, records, datetime.now(timezone.utc).timestamp()))
    try:
        times, attempts, finishes = execution(jobs, records, run)
    except DATA_ERRORS as error:
        gap("Longest execution path and test timings", error)
        return
    cost, path = longest(jobs, times)
    summary(f"Longest execution path {cost:g}s · {' → '.join(path)}")
    if event == "pull_request":
        joined_jobs(times, finishes)
    if "test" not in jobs:
        summary("No Rust tests selected. Added, removed, changed and estimated test wall time are not applicable.")
        return
    try:
        groups = load_groups(snapshot / "timings", (*GROUPS, *SHARDS, *PR_JOBS), UNMATCHED)
        cases = measurements(groups, run, revision, attempts)
    except DATA_ERRORS as error:
        gap("Test timings", error)
        return
    missing = UNMATCHED - groups.keys()
    if missing:
        summary(f"Optimized ARM timings unavailable for {', '.join(sorted(missing))}.")
    slow = sorted(((value, key) for key, (value, _) in cases.items() if value > 10), reverse=True)
    detail = "".join(f"\n    {value:.2f}s {display_name(key)}" for value, key in slow[:3])
    summary(f"{len(cases)} active tests measured · {len(slow)} over 10s. "
            f"Optimized ARM has no equivalent base run.\n{detail}")
    current = {key: value for key, value in cases.items() if value[1] not in ARM}
    try:
        previous = history(base, groups, snapshot / "main")
        summary(comparison(jobs, times, current, previous, groups))
    except DATA_ERRORS as error:
        gap("Base timings", error)


def report():
    try:
        main()
    except DATA_ERRORS as error:
        gap("Elapsed, dispatch wait, longest execution path and test timings", error)


if __name__ == "__main__":
    report()
