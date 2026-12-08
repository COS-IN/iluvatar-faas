#!/usr/bin/env python3
"""Build per-invocation features with function execution latency as target.

For sampled domain metrics, the worker records a sample only for selected
invocations. Samples are joined to invocation CSV rows by exact ``tid``;
missing samples stay empty rather than being interpolated or treated as zero.
The target is ``code_duration_sec * 1000``; E2E, worker and queue durations
are intentionally excluded from the predictor table.
"""

from __future__ import annotations

import argparse
import ast
import bisect
import csv
import json
import re
import statistics
from datetime import datetime
from pathlib import Path
from typing import Any


SAMPLE_MESSAGE = "[finesched][core-metrics] sampled assigned domain"
ASSIGNMENT_MESSAGE = "[finesched] assign_domain_to_function_request"
NUMBER = re.compile(r"[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")
WC_FIELDS = {
    "idle_while_loaded_ns", "idle_with_queued_events", "dispatch_calls",
    "dispatch_misses", "steal_attempts", "steal_successes", "enq_latency_hist",
}
WC_COUNTERS = tuple(sorted(WC_FIELDS - {"enq_latency_hist"}))


def scalar(value: Any) -> Any:
    """Convert Rust Option/Result debug strings to numbers where possible."""
    if value is None:
        return ""
    if isinstance(value, (int, float, bool)):
        return value
    text = str(value)
    if "None" in text or text in {"", "[]"}:
        return ""
    # Preserve structured per-core values (for example ``[(6, 1.2), ...]``)
    # instead of silently reducing them to the first number.
    if text.lstrip().startswith(("[", "(")):
        return text
    match = NUMBER.search(text)
    if match:
        try:
            return float(match.group())
        except ValueError:
            pass
    return text


def parse_dt(value: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None


def numeric(value: Any) -> float | None:
    try:
        result = float(value)
        return result if result == result and abs(result) != float("inf") else None
    except (TypeError, ValueError):
        return None


def histogram(value: Any) -> list[int] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return None
    if isinstance(value, (list, tuple)):
        try:
            return [int(item) for item in value]
        except (TypeError, ValueError):
            return None
    return None


def cpu_groups(result_dir: Path) -> dict[str, set[int]]:
    """Load the run's FineSched CPU topology from its effective config."""
    config_path = result_dir / "worker_config.json"
    if config_path.is_file():
        try:
            config = json.loads(config_path.read_text())
            groups = config["fineloadbalancing"]["preallocated_groups"].get("groups", [])
            parsed = {f"D{index}": {int(cpu) for cpu in group["cores"]}
                      for index, group in enumerate(groups) if group.get("cores")}
            if parsed:
                parsed["system"] = set().union(*parsed.values())
                return parsed
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            pass
    worker_log = result_dir / "worker1.log"
    if worker_log.is_file():
        with worker_log.open(errors="replace") as stream:
            for line in stream:
                try:
                    fields = json.loads(line).get("fields", {})
                    if fields.get("message") != "[finesched] effective CPU domain map":
                        continue
                    topology = ast.literal_eval(fields["domains"])
                    parsed = {f"D{int(domain)}": {int(cpu) for cpu in cpus}
                              for domain, cpus in topology}
                    parsed["system"] = set().union(*parsed.values())
                    return parsed
                except (json.JSONDecodeError, KeyError, TypeError, ValueError, SyntaxError):
                    continue
    return {"system": set(range(256))}


def read_worker(path: Path) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[int, Any]]]:
    samples: dict[str, dict[str, Any]] = {}
    assignments: dict[str, tuple[int, Any]] = {}
    with path.open(errors="replace") as stream:
        for line in stream:
            try:
                entry = json.loads(line)
                fields = entry.get("fields", {})
            except (json.JSONDecodeError, AttributeError):
                continue
            tid = str(fields.get("tid", ""))
            if not tid:
                continue
            message = fields.get("message")
            if message == SAMPLE_MESSAGE:
                sample = {}
                for key, value in fields.items():
                    if key in {"message", "tid", "fqdn"}:
                        continue
                    prefix = "wc_" if key in WC_FIELDS else "sampled_"
                    sample[f"{prefix}{key}"] = scalar(value)
                sample.update({"sample_timestamp": entry.get("timestamp", ""),
                               "sample_fqdn": fields.get("fqdn", "")})
                counts = histogram(fields.get("enq_latency_hist"))
                if counts is not None:
                    for index, count in enumerate(counts):
                        sample[f"wc_enq_latency_hist_bucket_{index}_total"] = count
                samples[tid] = sample
            elif message == ASSIGNMENT_MESSAGE:
                domain = fields.get("domain_id")
                used = fields.get("used_cores")
                if domain is None:
                    text = str(fields.get("domain_assigned", ""))
                    found = re.search(r"\bid:\s*(\d+)", text)
                    domain = found.group(1) if found else ""
                    found = re.search(r"\bused_cores:\s*(\d+(?:\.\d+)?)", text)
                    used = found.group(1) if found else ""
                assignments[tid] = (int(domain), scalar(used)) if str(domain).isdigit() else (-1, scalar(used))
    # FineSched counters are cumulative and per CPU. Derive interval features
    # only against the preceding sample from that same CPU; leave first samples
    # and counter resets unavailable rather than writing misleading zeros.
    ordered = sorted(samples.items(), key=lambda item: parse_dt(item[1].get("sample_timestamp")) or datetime.min)
    previous: dict[int, tuple[datetime, dict[str, Any], list[int] | None]] = {}
    for _, sample in ordered:
        cpu = numeric(sample.get("sampled_cpu"))
        when = parse_dt(sample.get("sample_timestamp"))
        if cpu is None or when is None:
            continue
        cpu_id = int(cpu)
        counts = histogram(sample.get("wc_enq_latency_hist"))
        prior = previous.get(cpu_id)
        if prior:
            prior_when, prior_sample, prior_hist = prior
            interval_seconds = (when - prior_when).total_seconds()
            sample["wc_interval_seconds"] = interval_seconds
            for name in WC_COUNTERS:
                current_value = numeric(sample.get(f"wc_{name}"))
                previous_value = numeric(prior_sample.get(f"wc_{name}"))
                delta = current_value - previous_value if current_value is not None and previous_value is not None else None
                delta = delta if delta is not None and delta >= 0 else None
                sample[f"wc_{name}_delta"] = delta if delta is not None else ""
                sample[f"wc_{name}_per_second"] = (
                    delta / interval_seconds if delta is not None and interval_seconds > 0 else ""
                )
            idle_delta = numeric(sample.get("wc_idle_while_loaded_ns_delta"))
            dispatch_delta = numeric(sample.get("wc_dispatch_calls_delta"))
            dispatch_miss_delta = numeric(sample.get("wc_dispatch_misses_delta"))
            steal_delta = numeric(sample.get("wc_steal_attempts_delta"))
            steal_success_delta = numeric(sample.get("wc_steal_successes_delta"))
            sample["wc_idle_while_loaded_fraction"] = (
                idle_delta / (interval_seconds * 1_000_000_000)
                if idle_delta is not None and interval_seconds > 0 else ""
            )
            sample["wc_dispatch_miss_ratio"] = (
                dispatch_miss_delta / dispatch_delta if dispatch_miss_delta is not None
                and dispatch_delta is not None and dispatch_delta > 0 else ""
            )
            sample["wc_steal_success_ratio"] = (
                steal_success_delta / steal_delta if steal_success_delta is not None
                and steal_delta is not None and steal_delta > 0 else ""
            )
            if counts is not None and prior_hist is not None and len(counts) == len(prior_hist):
                for index, (current, old) in enumerate(zip(counts, prior_hist)):
                    delta = current - old
                    sample[f"wc_enq_latency_hist_bucket_{index}_delta"] = delta if delta >= 0 else ""
                    sample[f"wc_enq_latency_hist_bucket_{index}_per_second"] = (
                        delta / interval_seconds if delta >= 0 and interval_seconds > 0 else ""
                    )
        previous[cpu_id] = (when, sample, counts)
    return samples, assignments


def read_perf(result_dir: Path, groups: dict[str, set[int]]) -> tuple[datetime | None, list[dict[str, Any]]]:
    path = result_dir / "perf-stat.csv"
    if not path.is_file():
        return None, []
    started = None
    for line in path.open(errors="replace"):
        if line.startswith("# started on "):
            try:
                started = datetime.strptime(line[13:].strip(), "%a %b %d %H:%M:%S %Y")
            except ValueError:
                pass
            break
    if started is None:
        return None, []

    intervals: dict[float, dict[str, dict[int, dict[str, list[float]]]]] = {}
    with path.open(errors="replace") as stream:
        for row in csv.reader(stream):
            if not row or row[0].startswith("#") or len(row) < 7:
                continue
            try:
                elapsed, value, running = float(row[0]), float(row[2]), float(row[6])
                cpu_text = row[1].removeprefix("CPU")
                cpu = int(cpu_text)
            except (ValueError, IndexError):
                continue
            event = row[4]
            events = intervals.setdefault(elapsed, {})
            cpus = events.setdefault(event, {})
            values = cpus.setdefault(cpu, {"value": [], "running": []})
            values["value"].append(value)
            values["running"].append(running)

    previous_end = 0.0
    result = []
    for elapsed in sorted(intervals):
        events = intervals[elapsed]
        features: dict[str, Any] = {
            "perf_interval_start_elapsed_s": previous_end,
            "perf_interval_end_elapsed_s": elapsed,
        }
        scopes = dict(groups)
        for event, cpus in events.items():
            for scope, cpu_set in scopes.items():
                selected = [values for cpu, values in cpus.items() if cpu in cpu_set]
                if not selected:
                    continue
                prefix = f"perf_{scope}_{event}"
                features[prefix] = sum(value for item in selected for value in item["value"])
                running = [value for item in selected for value in item["running"]]
                features[f"{prefix}_running_percent_mean"] = statistics.fmean(running) if running else ""
        result.append({"end_elapsed_s": elapsed, "features": features})
        previous_end = elapsed
    return started, result


def perf_features(timestamp: datetime | None, started: datetime | None,
                  intervals: list[dict[str, Any]]) -> dict[str, Any]:
    if timestamp is None or started is None or not intervals:
        return {}
    elapsed = (timestamp - started).total_seconds()
    ends = [interval["end_elapsed_s"] for interval in intervals]
    index = bisect.bisect_left(ends, elapsed)
    if index >= len(intervals):
        return {}
    interval = intervals[index]
    if elapsed < interval["features"]["perf_interval_start_elapsed_s"]:
        return {}
    return {
        **interval["features"],
        "perf_interval_age_ms": max(0.0, (interval["end_elapsed_s"] - elapsed) * 1000.0),
    }


def read_turbostat(result_dir: Path, groups: dict[str, set[int]]) -> tuple[datetime | None, list[dict[str, Any]]]:
    path = result_dir / "turbostat.txt"
    if not path.is_file():
        return None, []
    marker_path = result_dir / "profiling-start.txt"
    if marker_path.is_file():
        marker = parse_dt(marker_path.read_text().strip())
    else:
        marker = None
    if marker is None:
        return None, []

    lines = path.read_text(errors="replace").splitlines()
    if not lines:
        return marker, []
    headers = lines[0].split()
    cpu_index = headers.index("CPU") if "CPU" in headers else -1
    blocks: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for line in lines[1:]:
        values = line.split()
        if not values or values[0] == "L3" or cpu_index < 0 or len(values) <= cpu_index:
            continue
        row = dict(zip(headers, values))
        if row.get("CPU") == "-":
            if current:
                blocks.append(current)
            current = {"summary": row, "cpus": []}
        elif current:
            try:
                current["cpus"].append((int(row["CPU"]), row))
            except (KeyError, ValueError):
                continue
    if current:
        blocks.append(current)

    output = []
    identities = {"L3", "Core", "CPU"}
    for index, block in enumerate(blocks):
        features: dict[str, Any] = {"turbostat_interval_index": index}
        for name, value in block["summary"].items():
            if name in identities:
                continue
            parsed = numeric(value)
            if parsed is not None:
                features[f"turbostat_system_{name}"] = parsed
        for domain, cpus in groups.items():
            if domain == "system":
                continue
            rows = [row for cpu, row in block["cpus"] if cpu in cpus]
            if not rows:
                continue
            numeric_columns: dict[str, list[float]] = {}
            for row in rows:
                for name, value in row.items():
                    if name in identities:
                        continue
                    parsed = numeric(value)
                    if parsed is not None:
                        numeric_columns.setdefault(name, []).append(parsed)
            prefix = f"turbostat_{domain}_"
            for name, values in numeric_columns.items():
                features[f"{prefix}mean_{name}"] = statistics.fmean(values)
            busy_rows = [(numeric(row.get("Busy%")), numeric(row.get("Bzy_MHz")), numeric(row.get("IPC")))
                         for row in rows]
            busy_rows = [row for row in busy_rows if row[0] is not None]
            busy_total = sum(row[0] for row in busy_rows)
            features[f"{prefix}busy_cores"] = busy_total / 100.0
            features[f"{prefix}busy_weighted_mhz"] = (
                sum(busy * mhz for busy, mhz, _ in busy_rows if mhz is not None) / busy_total
                if busy_total else 0.0
            )
            features[f"{prefix}busy_weighted_ipc"] = (
                sum(busy * ipc for busy, _, ipc in busy_rows if ipc is not None) / busy_total
                if busy_total else 0.0
            )
            if "CorWatt" in numeric_columns:
                features[f"{prefix}sum_CorWatt"] = sum(numeric_columns["CorWatt"])
        output.append({"index": index, "features": features})
    return marker, output


def turbostat_features(timestamp: datetime | None, marker: datetime | None,
                       intervals: list[dict[str, Any]]) -> dict[str, Any]:
    if timestamp is None or marker is None or not intervals:
        return {}
    elapsed = (timestamp - marker).total_seconds()
    index = int(elapsed)
    if elapsed < 0 or index >= len(intervals):
        return {}
    return {
        **intervals[index]["features"],
        "turbostat_interval_age_ms": max(0.0, (index + 1 - elapsed) * 1000.0),
    }


def process(result_dir: Path) -> tuple[list[dict[str, Any]], list[str], int, int]:
    worker_log = result_dir / "worker1.log"
    invocation_files = sorted(result_dir.glob("output-*.csv"))
    if not worker_log.is_file() or len(invocation_files) != 1:
        raise SystemExit(f"expected worker1.log and exactly one output-*.csv in {result_dir}")
    samples, assignments = read_worker(worker_log)
    with invocation_files[0].open(newline="", errors="replace") as stream:
        rows = list(csv.DictReader(stream))
    groups = cpu_groups(result_dir)
    perf_started, perf_intervals = read_perf(result_dir, groups)
    turbo_started, turbo_intervals = read_turbostat(result_dir, groups)

    output_rows: list[dict[str, Any]] = []
    matched = 0
    for row in rows:
        tid = row.get("tid", "")
        sample = samples.get(tid, {})
        assignment = assignments.get(tid)
        if sample:
            matched += 1
        assigned_domain = row.get("assigned_domain_id", "")
        if not assigned_domain and assignment and assignment[0] >= 0:
            assigned_domain = assignment[0]
        try:
            domain_id = int(assigned_domain)
        except (TypeError, ValueError):
            domain_id = -1

        assignment_time = parse_dt(row.get("assignment_timestamp"))
        sample_time = parse_dt(sample.get("sample_timestamp"))
        code_sec = numeric(row.get("code_duration_sec"))
        # Preserve invocation identity and assignment-time context, but keep
        # measured durations/CPU usage out of X. Function execution is the
        # sole regression target; worker/E2E/queue timings are post-assignment
        # outcomes and can leak information into a predictor model.
        source_metadata = {
            key: value for key, value in row.items()
            if key in {
                "success", "function_name", "was_cold", "tid", "assignment_policy",
                "assignment_timestamp", "assignment_sample_timestamp",
                "assignment_sample_ordinal", "assignment_sample_every",
            }
        }
        base = {
            **source_metadata,
            **sample,
            "run": result_dir.name,
            "assigned_domain_id": assigned_domain,
            "sampled_used_cores": sample.get("sampled_used_cores", assignment[1] if assignment else ""),
            "target_function_execution_ms": code_sec * 1000 if code_sec is not None else "",
            "sample_age_ms": (sample_time - assignment_time).total_seconds() * 1000
            if sample_time and assignment_time else "",
            "assigned_domain_cpu_count": len(groups.get(f"D{domain_id}", set()))
            if domain_id >= 0 else "",
        }
        base.update(perf_features(assignment_time, perf_started, perf_intervals))
        base.update(turbostat_features(assignment_time, turbo_started, turbo_intervals))
        output_rows.append(base)

    columns: list[str] = []
    for row in output_rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    return output_rows, columns, len(rows), matched


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_dirs", nargs="+", type=Path,
                        help="result directories containing worker1.log and output-*.csv")
    parser.add_argument("--output", type=Path, required=True, help="combined dataset CSV")
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    all_rows: list[dict[str, Any]] = []
    columns: list[str] = []
    for result_dir in args.result_dirs:
        result_dir = result_dir.expanduser().resolve()
        run_rows, run_columns, count, matched = process(result_dir)
        for column in run_columns:
            if column not in columns:
                columns.append(column)
        all_rows.extend(run_rows)
        print(f"{result_dir.name}: {count} invocations, {matched} exact sampled-metric tids")
    if not columns:
        raise SystemExit("no result directories supplied")
    with args.output.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)
    print(f"Wrote {len(all_rows)} rows to {args.output}")


if __name__ == "__main__":
    main()
