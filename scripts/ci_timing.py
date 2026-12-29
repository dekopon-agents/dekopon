"""Report CI service time and confirm execution overruns using the base revision's policy."""
import hashlib
import html
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile


BUDGET = "scripts/test-budget.json"
SHARDS = ("shard-0", "shard-1", "shard-2")
GROUPS = ("gateway", "integration-0", "integration-1", "docs")
ARM = ("dekopon-broker", "dekopon-broker-host", "dekopon-brokerd")
OPTIMIZED = "Wasmtime optimization / Wasmtime optimization (ubuntu-24.04-arm, "
NAMES = {
    "changes": "classify CI changes", "lint": "format and lint", "release_check": "check release CLIs",
    "examples": "provider examples", "quality_checks": "quality checks (stable)",
    "builder": "Rust test builder", "test": "test (Rust)", "arm": "broker-host components (Linux ARM64)",
    "docs_check": "documentation checks", "package": "package crates", "cli": "CLI smoke tests",
    "deny": "dependency policy", "chart_checks": "Render, package and install the chart",
    "chart": "helm chart", "otel": "OTLP OpenObserve smoke test",
    **{key: f"Rust tests ({key})" for key in GROUPS},
    **{key: f"Rust test shard ({key[-1]})" for key in SHARDS},
    **{key: OPTIMIZED + key + ")" for key in ARM},
}
AUX = {"examples": "examples", "arm": "arm", "dekopon-broker": "dekopon-broker",
       "dekopon-broker-host": "dekopon-broker-host",
       **{f"dekopon-brokerd-{part}": "dekopon-brokerd" for part in ("units", "integration", "docs")}}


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


def policy(path):
    limits = read(path)
    if not isinstance(limits, dict):
        raise ValueError("budget must be an object")
    errors = []
    fields = {"workflow_seconds", "test_seconds", "execution", "tests"}
    for name in sorted(limits.keys() ^ fields):
        errors.append(f"unknown or missing key {name}")
    for name in ("execution", "tests"):
        if not isinstance(limits.get(name), dict):
            errors.append(f"{name} must be an object")
            continue
        if name == "execution":
            for key in limits[name].keys() - {"pull_request", "merge_group"}:
                errors.append(f"unknown event {key}")
        for key, value in limits[name].items():
            if not key or not seconds(value) or not value:
                errors.append(f"invalid seconds for {name}.{key}")
    for key in ("test_seconds", "workflow_seconds"):
        if not seconds(limits.get(key)) or not limits[key]:
            errors.append(f"invalid {key}")
    if errors:
        raise ValueError(", ".join(errors))
    return limits


def graph(event, flags):
    jobs = {"changes": (), "lint": (), "release_check": ()}
    if event == "merge_group":
        return jobs
    rust, build, chart, docs, otel = (flags.get("run_" + key) != "false"
                                      for key in ("rust", "build", "chart", "docs", "otel"))
    if rust:
        jobs.update({key: ("changes",) for key in ("quality_checks", "builder", "arm", *GROUPS, *ARM)})
        jobs["examples"] = ("changes", "release_check")
        jobs.update({key: ("builder",) for key in SHARDS})
        jobs["test"] = (*GROUPS, *SHARDS)
    if rust or build or chart:
        jobs["package"] = ("changes", "quality_checks")
    if rust or chart:
        jobs["cli"] = ("changes",)
    if build:
        jobs["deny"] = ("changes", "arm")
    if docs:
        jobs["docs_check"] = ("changes", "package")
    if chart:
        jobs["chart_checks"] = ("changes",)
        jobs["chart"] = ("chart_checks", "cli")
    if otel:
        jobs["otel"] = ("changes", "chart_checks")
    return jobs


def longest(jobs, times):
    paths = {}
    for key, parents in jobs.items():
        cost, path = max((paths[parent] for parent in parents if parent in jobs), default=(0, []))
        paths[key] = cost + times[key], path + [key]
    return max(paths.values())


def stamp(value):
    return datetime.fromisoformat(value).timestamp()


def execution(jobs, records, run, prefix=""):
    by_name = unique((r["name"], r) for r in records if r["conclusion"] != "skipped")
    times = {}
    attempts = {}
    for key in jobs:
        name = prefix + NAMES[key]
        row = by_name.get(name)
        if not row or not row["completed_at"] or row["conclusion"] != "success":
            raise ValueError(f"missing successful job timing for {name}")
        runner = "ubuntu-24.04-arm" if key in (*ARM, "arm") else "ubuntu-24.04"
        if (row["run_id"] != run["id"] or row["head_sha"] != run["head_sha"]
                or runner not in row["labels"] or not 1 <= row["run_attempt"] <= run["run_attempt"]):
            raise ValueError(f"wrong run, attempt or runner for {name}")
        attempts[key] = row["run_attempt"]
        times[key] = stamp(row["completed_at"]) - stamp(row["started_at"])
        if times[key] < 0:
            raise ValueError(f"negative execution time for {name}")
    return times, attempts


def service(run, records, now, limit):
    start = stamp(run["created_at"])
    current = [stamp(r["started_at"]) for r in records if r["run_attempt"] == run["run_attempt"]
               and r["started_at"] and r["conclusion"] != "skipped"]
    if not current:
        raise ValueError("missing dispatch time for this attempt")
    wait = min(current) - stamp(run["run_started_at"] if run["run_attempt"] > 1 else run["created_at"])
    elapsed = now - start
    return (f"{'Service MISS' if elapsed > limit else 'Service met'} · elapsed {elapsed:.0f}s / {limit:g}s "
            f"through this check · dispatch wait {wait:.0f}s · attempt {run['run_attempt']}")


def load_groups(directory, expected):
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
    if groups.keys() != set(expected):
        raise ValueError(f"missing or unexpected timing groups {sorted(groups.keys() ^ set(expected))}")
    return groups


def measurements(groups, run, revision, attempts, base=None):
    cases = {}
    samples = {}
    for key, row in groups.items():
        fields = {"identity", "venue", "selection", "lock", "event", "head", "base", "cases", "samples", "roster"}
        if not isinstance(row, dict):
            raise ValueError(f"invalid timing record for {key}")
        if row.keys() != fields:
            raise ValueError(f"unknown or missing timing fields for {key}: {sorted(row.keys() ^ fields)}")
        job = AUX.get(key, key)
        if run["event"] == "push" and key == "docs":
            job = "builder"
        ident = row["identity"]
        if set(ident) != {"revision", "run_id", "run_attempt"}:
            raise ValueError(f"unknown or missing identity fields for {key}")
        if (ident["revision"] != revision or ident["run_id"] != str(run["id"])
                or ident["run_attempt"] != str(attempts[job]) or row["event"] != run["event"]
                or row["head"] != run["head_sha"] or row["base"] != base):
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
        prefix = key + ":" if key in AUX else "doc:" if key == "docs" else ""
        roster = []
        active = set()
        if not isinstance(row["cases"], dict) or not isinstance(row["samples"], dict):
            raise ValueError(f"invalid cases or samples for {key}")
        for target, rows in row["cases"].items():
            if not target or not isinstance(rows, dict):
                raise ValueError(f"invalid target for {key}")
            for name, value in rows.items():
                if not name or len(name) > 1024:
                    raise ValueError(f"invalid test name for {key}")
                case = prefix + target + "::" + name
                roster.append((target, name, value is None))
                if value is not None:
                    if case in cases or not seconds(value):
                        raise ValueError(f"duplicate or invalid timing for {case}")
                    active.add(case)
                    cases[case] = (value, job)
        digest = hashlib.sha256(json.dumps(sorted(roster)).encode()).hexdigest()
        if digest != row["roster"] or not row["cases"] or (not active and key != "dekopon-brokerd-docs"):
            raise ValueError(f"missing or changed test roster for {key}")
        for case, values in row["samples"].items():
            if case in samples or case not in active:
                raise ValueError(f"unexpected confirmation for {case}")
            samples[case] = values
    return cases, samples


def test_results(cases, samples, limits, previous):
    failures = []
    for case, (initial, _) in sorted(cases.items()):
        budget = limits["tests"].get(case, limits["test_seconds"])
        if initial <= budget:
            continue
        values = samples.get(case)
        if not isinstance(values, list) or len(values) != 5 or not all(map(seconds, values)):
            raise ValueError(f"missing five valid confirmation timings for {case}")
        typical = statistics.median(values)
        if sum(value > budget for value in values) < 4:
            continue
        line = f"tests.{case}" if case in limits["tests"] else "test_seconds"
        delta = f"{typical - previous[case][0]:+.2f}s vs base" if case in previous else "base unavailable or new"
        failures.append(f"{case}: median {typical:.2f}s ({delta}), {typical - budget:+.2f}s above "
                        f"{budget:g}s at {BUDGET}#{line}. Reproduce with gh run rerun {os.environ['GITHUB_RUN_ID']}.")
    return failures


def comparison(jobs, times, cases, previous, workers):
    added = cases.keys() - previous.keys()
    removed = previous.keys() - cases.keys()
    shared = cases.keys() & previous.keys()
    plus = sum(cases[k][0] for k in sorted(added))
    minus = sum(previous[k][0] for k in sorted(removed))
    changes = {k: cases[k][0] - previous[k][0] for k in sorted(shared)}
    estimate = times.copy()
    for k in sorted(cases):
        value, job = cases[k]
        estimate[job] -= changes.get(k, value) / workers
    targets = {key.split("::", 1)[0]: job for key, (_, job) in sorted(cases.items())}
    for k in sorted(removed):
        value, job = previous[k]
        target = k.split("::", 1)[0]
        job = targets.get(target, "gateway" if job == "builder" else job)
        estimate[job] += value / workers
    wall = longest(jobs, times)[0] - longest(jobs, estimate)[0]
    deltas = {key: cases[key][0] for key in added}
    deltas.update({key: -previous[key][0] for key in removed})
    deltas.update(changes)
    largest = sorted(deltas, key=lambda key: (-abs(deltas[key]), key))[:10]
    detail = "".join(f"\n    {deltas[key]:+.2f}s {'added' if key in added else 'removed' if key in removed else 'shared'} "
                     f"{html.escape(' '.join(key.split()))}" for key in largest)
    return (f"Added {len(added)} (+{plus:.2f}s), removed {len(removed)} (-{minus:.2f}s), "
            f"changed time across {len(shared)} shared tests ({sum(changes.values()):+.2f}s). "
            f"Estimated wall change {wall:+.2f}s at {workers} workers on the selected paths.\n{detail}")


def confirmed(initial, fresh, base, limit):
    return min(initial, fresh) > limit and (base <= limit or fresh - base > max(1, base * .15))


def api(route):
    command = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/{route}"]
    return json.loads(subprocess.check_output(command, timeout=30))


def jobs_for(run, snapshot=None):
    jobs = {}
    latest = run["run_attempt"]
    for attempt in range(latest, max(latest - 4, 0), -1):
        result = (read(snapshot / f"jobs-{attempt}.json") if snapshot else
                  api(f"runs/{run['id']}/attempts/{attempt}/jobs?per_page=100"))
        if result["total_count"] != len(result["jobs"]) or result["total_count"] > 100:
            raise ValueError("more than 100 jobs or incomplete job response")
        rows = unique((r["name"], r) for r in result["jobs"] if r["conclusion"] != "skipped")
        for key, row in rows.items():
            # Actions copies reused jobs into a new attempt with their original start time and a new creation time.
            if row["started_at"] and stamp(row["started_at"]) < stamp(row["created_at"]):
                continue
            jobs.setdefault(key, row)
    return list(jobs.values())


def history(base, groups):
    runs = api(f"workflows/ci.yml/runs?event=push&branch=main&head_sha={base}&status=success&per_page=3")
    candidates = [r for r in runs["workflow_runs"] if r["head_sha"] == base and r["event"] == "push"]
    if not candidates:
        raise ValueError("no successful main measurements for this base")
    run = min(candidates, key=lambda r: r["id"])
    with tempfile.TemporaryDirectory() as folder:
        subprocess.run(["gh", "run", "download", str(run["id"]), "--repo", os.environ["GITHUB_REPOSITORY"],
                        "--name", "timing-workspace", "--name", "timing-arm", "--name", "timing-examples",
                        "--dir", folder], check=True, timeout=45)
        old = load_groups(Path(folder, "timing-workspace"), ("builder", "docs", *SHARDS))
        for key in ("arm", "examples"):
            old.update(load_groups(Path(folder, "timing-" + key), (key,)))
    _, attempts = execution(("builder", *SHARDS, "arm", "examples"), jobs_for(run), run)
    previous, _ = measurements(old, run, base, attempts, old["builder"]["base"])
    for key, row in old.items():
        current = groups[key if key in AUX or key == "docs" else "gateway"]
        if any(row[field] != current[field] for field in ("venue", "selection", "lock")):
            raise ValueError(f"incompatible base runner, toolchain, selection or lock for {key}")
    return previous


def summary(text):
    print(text)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        print(text, end="\n\n", file=stream)


def main():
    event = os.environ["GITHUB_EVENT_NAME"]
    base = os.environ["SOURCE_BASE"]
    bootstrap = sys.argv[1] == "bootstrap"
    snapshot = Path(os.environ["RUNNER_TEMP"]) if bootstrap else None
    run = read(snapshot / "run.json") if snapshot else api("runs/" + os.environ["GITHUB_RUN_ID"])
    if (run["event"] != event or str(run["id"]) != os.environ["GITHUB_RUN_ID"]
            or str(run["run_attempt"]) != os.environ["GITHUB_RUN_ATTEMPT"]
            or run["head_sha"] != os.environ["SOURCE_HEAD"]):
        raise ValueError("wrong workflow revision or attempt")
    limits = policy(Path(__file__).with_name("test-budget.json") if bootstrap else Path(BUDGET))
    records = jobs_for(run, snapshot)
    jobs = graph(event, json.loads(os.environ["FLAGS"]))
    limit = limits["workflow_seconds"]
    if bootstrap:
        summary("No trusted base policy yet. Proposed limits are shown for review only.")
    if event == "merge_group" or "test" in jobs:
        limit = limits["execution"].get(event, limit)
    summary(f"### {event} · tested {os.environ['GITHUB_SHA']} · base {base}")
    summary(service(run, records, datetime.now(timezone.utc).timestamp(), limits["workflow_seconds"]))
    try:
        times, attempts = execution(jobs, records, run)
    except ValueError:
        summary("Longest path, test changes and wall estimate unavailable because selected jobs did not finish successfully.")
        raise
    cost, path = longest(jobs, times)
    summary(f"Longest execution path {cost:g}s / {limit:g}s · {' → '.join(path)}")
    if sys.argv[1] == "finish":
        if os.environ.get("RESULT", "success") != "success":
            return
        if os.environ["REPLAY"] != str(cost > limit).lower():
            raise ValueError("missing or inconsistent initial decision, re-run all jobs")
        if cost > limit:
            results = {}
            for side in ("base", "head"):
                durations, trials = execution(jobs, records, run, f"Confirm {side} / ")
                if set(trials.values()) != {run["run_attempt"]}:
                    raise ValueError("incomplete fresh confirmation, re-run all jobs")
                results[side] = longest(jobs, durations)[0]
            head, parent = results["head"], results["base"]
            summary(f"Fresh selected execution {head:g}s, matched base {parent:g}s ({head-parent:+g}s).")
            if confirmed(cost, head, parent, limit):
                line = f"execution.{event}" if limit != limits["workflow_seconds"] else "workflow_seconds"
                raise ValueError(f"confirmed execution excess +{head-limit:g}s at {BUDGET}#{line}. "
                                 f"Reproduce with gh run rerun {run['id']}.")
            summary("Overrun not confirmed on fresh runners or also present on the matched base.")
        return
    if "test" in jobs:
        try:
            groups = load_groups(Path(os.environ["TIMINGS"]), (*GROUPS, *SHARDS, *AUX))
            cases, samples = measurements(groups, run, os.environ["GITHUB_SHA"], attempts, base)
        except (ValueError, KeyError, TypeError, OSError):
            summary("Test changes and wall estimate unavailable. Selected test measurements are missing or invalid.")
            raise
        current = {key: value for key, value in cases.items() if value[1] not in ARM}
        previous = {}
        try:
            if bootstrap:
                raise ValueError("base predates test measurements")
            previous = history(base, groups)
        except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError) as error:
            summary(f"Base timings unavailable ({error}). Added, removed, changed and estimated wall time unavailable.")
        else:
            workers = groups["gateway"]["venue"]
            summary(comparison(jobs, times, current, previous, int(workers["threads"] or workers["cpus"])))
        summary(f"{len(cases)} active tests including ARM and provider runs. "
                f"Optimized ARM has no equivalent base run. {len(samples)} cases sampled five more times.")
        if bootstrap:
            above = sum(value > limits["test_seconds"] for value, _ in cases.values())
            summary(f"Tests above the proposed {limits['test_seconds']:g}s default: {above}.")
        failures = [] if bootstrap else test_results(cases, samples, limits, previous)
        if failures:
            raise ValueError("\n".join(failures))
    else:
        summary("No Rust tests selected. Added, removed, changed and estimated test wall time are not applicable.")
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        print(f"replay={str(not bootstrap and cost > limit).lower()}", file=stream)


def check():
    try:
        main()
    except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError) as error:
        summary(f"**Timing check failed**\n\n    {str(error)[:16000].replace(chr(10), chr(10) + '    ')}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(check())
