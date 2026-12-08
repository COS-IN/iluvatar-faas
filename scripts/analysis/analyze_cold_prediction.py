#!/usr/bin/env python3
"""Compare minheap_ed cold predictions with cold-start events in a worker log.

By default, a successful invocation with a matching "Container cold start
completed" event is labeled cold; one without that event is labeled warm. The
warm label is a log-based proxy: shared/concurrent container creation can make
the cold-start event belong to a different tid. Pass --outcomes-csv to use the
load generator's was_cold field as the actual outcome instead.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any


def read_worker_log(path: Path) -> dict[str, dict[str, Any]]:
    invocations: dict[str, dict[str, Any]] = {}
    with path.open(errors="replace") as stream:
        for line_number, line in enumerate(stream, 1):
            try:
                entry = json.loads(line)
                fields = entry.get("fields", {})
                message = fields.get("message", "")
                tid = fields.get("tid")
                if not tid or tid in {"Startup", "DISPATCHER_INVOKER_LOG"}:
                    continue
                row = invocations.setdefault(
                    str(tid),
                    {"tid": str(tid), "prediction": None, "prediction_state": None,
                     "fqdn": None, "completed": False, "cold_start_completed": False,
                     "cold_start_attempted": False, "log_line": line_number},
                )
                if message.startswith("Added item to queue minheap"):
                    state = fields.get("anticipated_state")
                    if state in {"Cold", "Warm", "Prewarm"}:
                        # Requeues can generate another estimate; retain the latest.
                        row["prediction_state"] = state.lower()
                        row["prediction"] = state == "Cold"
                elif message == "Trying to cold start a new container":
                    row["cold_start_attempted"] = True
                    row["fqdn"] = row["fqdn"] or fields.get("fqdn")
                elif message == "Container cold start completed":
                    row["cold_start_completed"] = True
                elif message == "Invocation complete":
                    row["completed"] = True
                    row["fqdn"] = fields.get("fqdn") or row["fqdn"]
                elif message == "Abandoning attempt to run invocation after error":
                    row["failed"] = True
            except (json.JSONDecodeError, TypeError):
                continue
    return invocations


def read_outcomes_csv(path: Path) -> dict[str, dict[str, Any]]:
    outcomes: dict[str, dict[str, Any]] = {}
    with path.open(newline="", errors="replace") as stream:
        for row in csv.DictReader(stream):
            tid = row.get("tid", "").strip()
            if not tid:
                continue
            cold = row.get("was_cold", "").strip().lower()
            success = row.get("success", "true").strip().lower()
            outcomes[tid] = {
                "cold": cold == "true" if cold in {"true", "false"} else None,
                "success": success not in {"false", "0", "failed"},
                "fqdn": row.get("fqdn") or row.get("function_name"),
            }
    return outcomes


def safe_div(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.1%}"


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    tp = sum(r["prediction"] and r["outcome"] for r in rows)
    tn = sum(not r["prediction"] and not r["outcome"] for r in rows)
    fp = sum(r["prediction"] and not r["outcome"] for r in rows)
    fn = sum(not r["prediction"] and r["outcome"] for r in rows)
    return {
        "n": len(rows), "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "accuracy": safe_div(tp + tn, len(rows)),
        "precision": safe_div(tp, tp + fp),
        "recall": safe_div(tp, tp + fn),
        "specificity": safe_div(tn, tn + fp),
        "false_positive_rate": safe_div(fp, fp + tn),
        "false_negative_rate": safe_div(fn, fn + tp),
        "predicted_cold_rate": safe_div(tp + fp, len(rows)),
        "actual_cold_rate": safe_div(tp + fn, len(rows)),
    }


def print_summary(label: str, rows: list[dict[str, Any]], file: Any = sys.stdout) -> None:
    s = summarize(rows)
    print(
        f"{label}: n={s['n']}  TP={s['tp']} FP={s['fp']} "
        f"FN={s['fn']} TN={s['tn']}  accuracy={pct(s['accuracy'])} "
        f"precision={pct(s['precision'])} recall={pct(s['recall'])} "
        f"FPR={pct(s['false_positive_rate'])} FNR={pct(s['false_negative_rate'])}",
        file=file,
    )


def cold_case_count(rows: list[dict[str, Any]], predicted_cold: bool) -> tuple[int, int]:
    cohort = [row for row in rows if row["prediction"] is predicted_cold]
    actual_cold = sum(row["outcome"] is True for row in cohort)
    return actual_cold, len(cohort)


def print_cold_cases(label: str, rows: list[dict[str, Any]], file: Any) -> None:
    n = len(rows)
    pred_cold_actual_cold, predicted_cold_n = cold_case_count(rows, True)
    pred_warm_actual_cold, predicted_warm_n = cold_case_count(rows, False)
    print(f"{label} (n={n})", file=file)
    print(
        "  predicted_cold, actual_cold: "
        f"{pred_cold_actual_cold}/{n} ({pct(safe_div(pred_cold_actual_cold, n))} of all); "
        f"{pred_cold_actual_cold}/{predicted_cold_n} "
        f"({pct(safe_div(pred_cold_actual_cold, predicted_cold_n))} of predicted_cold)",
        file=file,
    )
    print(
        "  predicted_warm, actual_cold: "
        f"{pred_warm_actual_cold}/{n} ({pct(safe_div(pred_warm_actual_cold, n))} of all); "
        f"{pred_warm_actual_cold}/{predicted_warm_n} "
        f"({pct(safe_div(pred_warm_actual_cold, predicted_warm_n))} of predicted_warm)",
        file=file,
    )


def print_function_table(by_fqdn: dict[str, list[dict[str, Any]]], file: Any) -> None:
    print("By FQDN (count; % within prediction group; % of all scored for FQDN):", file=file)
    print("  FQDN | n | predicted_cold, actual_cold | predicted_warm, actual_cold", file=file)
    for fqdn, rows in sorted(by_fqdn.items()):
        cold_count, predicted_cold_n = cold_case_count(rows, True)
        missed_count, predicted_warm_n = cold_case_count(rows, False)
        n = len(rows)
        cold = (
            f"{cold_count} ({pct(safe_div(cold_count, predicted_cold_n))}; "
            f"{pct(safe_div(cold_count, n))})"
        )
        missed = (
            f"{missed_count} ({pct(safe_div(missed_count, predicted_warm_n))}; "
            f"{pct(safe_div(missed_count, n))})"
        )
        print(f"  {fqdn} | {n} | {cold} | {missed}", file=file)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker_log", type=Path, help="JSONL worker log")
    parser.add_argument("--outcomes-csv", type=Path,
                        help="load-generator CSV with tid, was_cold (and optionally success/function_name)")
    parser.add_argument("--output", type=Path, help="write per-invocation joined CSV (default: stdout)")
    args = parser.parse_args()

    invocations = read_worker_log(args.worker_log)
    csv_outcomes = read_outcomes_csv(args.outcomes_csv) if args.outcomes_csv else None
    rows: list[dict[str, Any]] = []
    scored: list[dict[str, Any]] = []
    skipped = Counter()
    for tid, item in invocations.items():
        if item["prediction"] is None:
            skipped["no_prediction"] += 1
            continue
        outcome: bool | None = None
        source = "unknown"
        fqdn = item["fqdn"]
        if csv_outcomes is not None:
            actual = csv_outcomes.get(tid)
            if actual is None:
                skipped["no_csv_outcome"] += 1
            elif not actual["success"] or actual["cold"] is None:
                skipped["failed_or_missing_outcome"] += 1
            else:
                outcome, source = actual["cold"], "was_cold"
                fqdn = actual["fqdn"] or item["fqdn"]
        else:
            if not item["completed"]:
                skipped["not_completed"] += 1
            else:
                outcome = item["cold_start_completed"]
                source = "cold_start_event_proxy"
        joined = {
            "tid": tid, "fqdn": fqdn or "unknown",
            "prediction": item["prediction"], "prediction_state": item["prediction_state"],
            "outcome": "" if outcome is None else outcome, "outcome_source": source,
            "cold_start_attempted": item["cold_start_attempted"],
        }
        rows.append(joined)
        if outcome is not None:
            scored.append({**joined, "outcome": outcome})

    out_path = args.output
    if out_path:
        stream = out_path.open("w", newline="")
    else:
        stream = sys.stdout
    columns = ["tid", "fqdn", "prediction", "prediction_state", "outcome", "outcome_source", "cold_start_attempted"]
    writer = csv.DictWriter(stream, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)
    if out_path:
        stream.close()

    print(f"\nWorker log: {args.worker_log}", file=sys.stderr)
    print(f"Prediction records exported: {len(rows)}; scored: {len(scored)}; "
          f"skipped/detail: {dict(skipped)}", file=sys.stderr)
    report_stream = sys.stdout if out_path else sys.stderr
    print("Cold prediction cases:", file=report_stream)
    print_cold_cases("Global", scored, report_stream)
    print_summary("  Confusion summary", scored, report_stream)
    by_fqdn: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in scored:
        by_fqdn[row["fqdn"]].append(row)
    print_function_table(by_fqdn, report_stream)
    if csv_outcomes is None:
        print("Outcome caveat: warm means invocation completed without a matching cold-start-completed event. "
              "Use --outcomes-csv for the load generator's per-invocation was_cold field.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
