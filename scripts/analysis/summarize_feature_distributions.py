#!/usr/bin/env python3
"""Summarize every column in a features-per-invocation regression dataset."""

from __future__ import annotations

import argparse
import csv
import math
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np


TARGET = "target_function_execution_ms"
IDENTIFIER_COLUMNS = {
    "tid", "run", "assignment_timestamp", "assignment_sample_timestamp", "sample_timestamp", "sample_fqdn",
    "sampled_fqdn", "container_start_begin", "container_start_end",
}
STRUCTURED_COLUMNS = {"wc_enq_latency_hist", "sampled_domain_core_power_watts"}


def parse_number(value: Any) -> float | None:
    if value is None or str(value).strip() == "":
        return None
    text = str(value).strip().lower()
    if text == "true":
        return 1.0
    if text == "false":
        return 0.0
    try:
        number = float(text)
        return number if math.isfinite(number) else None
    except ValueError:
        return None


def clean(value: Any) -> str:
    return "" if value is None else str(value).strip()


def summarize_column(name: str, values: list[str], n_rows: int) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    present = [value for value in values if value != ""]
    missing = n_rows - len(present)
    numeric = [parse_number(value) for value in present]
    all_numeric = bool(numeric) and all(value is not None for value in numeric)
    unique = len(set(present))
    role = "target" if name == TARGET else "metadata" if name in IDENTIFIER_COLUMNS else "feature"
    counts: list[dict[str, Any]] = []

    base: dict[str, Any] = {
        "column": name,
        "role": role,
        "kind": "numeric" if all_numeric else "structured" if name in STRUCTURED_COLUMNS else "categorical/text",
        "rows": n_rows,
        "non_missing": len(present),
        "missing": missing,
        "missing_percent": 100 * missing / n_rows if n_rows else 0.0,
        "unique_non_missing": unique,
        "zero_percent": "",
        "mean": "",
        "std_sample": "",
        "min": "",
        "p01": "",
        "p05": "",
        "p25": "",
        "median": "",
        "p75": "",
        "p95": "",
        "p99": "",
        "max": "",
        "skew": "",
        "mode": "",
        "mode_count": "",
    }
    if all_numeric:
        numbers = np.asarray(numeric, dtype=float)
        quantiles = np.percentile(numbers, [1, 5, 25, 50, 75, 95, 99])
        base.update({
            "zero_percent": 100 * float(np.count_nonzero(numbers == 0)) / len(numbers),
            "mean": float(np.mean(numbers)),
            "std_sample": float(np.std(numbers, ddof=1)) if len(numbers) > 1 else 0.0,
            "min": float(np.min(numbers)),
            "p01": float(quantiles[0]),
            "p05": float(quantiles[1]),
            "p25": float(quantiles[2]),
            "median": float(quantiles[3]),
            "p75": float(quantiles[4]),
            "p95": float(quantiles[5]),
            "p99": float(quantiles[6]),
            "max": float(np.max(numbers)),
            "skew": float((np.mean((numbers - np.mean(numbers)) ** 3) / np.std(numbers) ** 3)
                          if np.std(numbers) > 0 else 0.0),
        })
    elif role != "metadata" and 0 < unique <= 100:
        frequency = Counter(present)
        base["mode"], base["mode_count"] = frequency.most_common(1)[0]
        counts = [
            {"column": name, "value": value, "count": count,
             "percent_non_missing": 100 * count / len(present)}
            for value, count in sorted(frequency.items(), key=lambda item: (-item[1], item[0]))
        ]
    return base, counts


def markdown_table(headers: list[str], rows: list[dict[str, Any]]) -> list[str]:
    result = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    for row in rows:
        cells = []
        for header in headers:
            value = row.get(header, "")
            if isinstance(value, float):
                cells.append(f"{value:.5g}")
            else:
                cells.append(str(value).replace("|", "\\|"))
        result.append("| " + " | ".join(cells) + " |")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path, help="features-per-invocation CSV")
    parser.add_argument("--output-dir", type=Path, help="defaults to <dataset-stem>-distribution")
    args = parser.parse_args()
    dataset = args.dataset.expanduser().resolve()
    output_dir = (args.output_dir or dataset.with_name(dataset.stem + "-distribution")).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    with dataset.open(newline="", errors="replace") as stream:
        reader = csv.DictReader(stream)
        rows = list(reader)
        columns = list(reader.fieldnames or [])
    if not rows:
        raise SystemExit(f"no rows in {dataset}")

    profiles = []
    category_counts = []
    for column in columns:
        profile, counts = summarize_column(column, [clean(row.get(column)) for row in rows], len(rows))
        profiles.append(profile)
        category_counts.extend(counts)

    profile_fields = list(profiles[0])
    with (output_dir / "feature_distributions.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=profile_fields)
        writer.writeheader()
        writer.writerows(profiles)
    with (output_dir / "categorical_frequencies.csv").open("w", newline="") as stream:
        fields = ["column", "value", "count", "percent_non_missing"]
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(category_counts)

    numeric_profiles = [profile for profile in profiles if profile["kind"] == "numeric"]
    feature_profiles = [profile for profile in numeric_profiles if profile["role"] == "feature"]
    missing_rank = sorted(feature_profiles, key=lambda row: row["missing_percent"], reverse=True)
    variance_rank = sorted(feature_profiles, key=lambda row: row["std_sample"], reverse=True)
    target_profile = next((profile for profile in profiles if profile["column"] == TARGET), None)

    report = [
        "# Feature distribution summary", "",
        f"Dataset: `{dataset}`", "",
        f"Rows: {len(rows)}; columns: {len(columns)}.",
        f"Numeric features: {len(feature_profiles)}; numeric target: {int(target_profile is not None)}.",
        "Numeric percentiles are computed over non-missing values. Categorical frequencies are in `categorical_frequencies.csv`; high-cardinality IDs and timestamps are marked as metadata and omitted from frequency tables.",
        "",
        "## Target distribution", "",
    ]
    if target_profile:
        report.extend(markdown_table(
            ["Column", "N", "Missing", "Mean", "Std", "Min", "P05", "Median", "P95", "Max"],
            [{"Column": target_profile["column"], "N": target_profile["non_missing"],
              "Missing": target_profile["missing"], "Mean": target_profile["mean"],
              "Std": target_profile["std_sample"], "Min": target_profile["min"],
              "P05": target_profile["p05"], "Median": target_profile["median"],
              "P95": target_profile["p95"], "Max": target_profile["max"]}],
        ))
    report.extend(["", "## Numeric feature distributions", ""])
    report.extend(markdown_table(
        ["Feature", "N", "Missing %", "Unique", "Mean", "Std", "P01", "P25", "Median", "P75", "P99", "Min", "Max"],
        [{"Feature": row["column"], "N": row["non_missing"], "Missing %": row["missing_percent"],
          "Unique": row["unique_non_missing"], "Mean": row["mean"], "Std": row["std_sample"],
          "P01": row["p01"], "P25": row["p25"], "Median": row["median"], "P75": row["p75"],
          "P99": row["p99"], "Min": row["min"], "Max": row["max"]}
         for row in feature_profiles],
    ))
    categorical_features = [
        row for row in profiles
        if row["role"] == "feature" and row["kind"] != "numeric"
    ]
    report.extend(["", "## Categorical and structured features", ""])
    report.extend(markdown_table(
        ["Feature", "Kind", "Observed", "Missing %", "Unique", "Mode", "Mode count"],
        [{"Feature": row["column"], "Kind": row["kind"], "Observed": row["non_missing"],
          "Missing %": row["missing_percent"], "Unique": row["unique_non_missing"],
          "Mode": row["mode"], "Mode count": row["mode_count"]}
         for row in categorical_features],
    ))
    report.extend(["", "## Most-missing numeric features", ""])
    report.extend(markdown_table(
        ["Feature", "Missing %", "Observed", "Unique"],
        [{"Feature": row["column"], "Missing %": row["missing_percent"],
          "Observed": row["non_missing"], "Unique": row["unique_non_missing"]}
         for row in missing_rank[:20]],
    ))
    report.extend(["", "## Highest-variance numeric features", ""])
    report.extend(markdown_table(
        ["Feature", "Std", "P05", "Median", "P95", "Min", "Max"],
        [{"Feature": row["column"], "Std": row["std_sample"], "P05": row["p05"],
          "Median": row["median"], "P95": row["p95"], "Min": row["min"], "Max": row["max"]}
         for row in variance_rank[:20]],
    ))
    (output_dir / "distribution_summary.md").write_text("\n".join(report) + "\n")

    print(f"Rows: {len(rows)}; columns: {len(columns)}; numeric features: {len(feature_profiles)}")
    if target_profile:
        print(f"Target execution ms: mean={target_profile['mean']:.3f}, median={target_profile['median']:.3f}, p05={target_profile['p05']:.3f}, p95={target_profile['p95']:.3f}")
    print("Most-missing features:")
    for row in missing_rank[:8]:
        print(f"  {row['column']}: {row['missing_percent']:.1f}% missing ({row['non_missing']} observed)")
    print(f"Wrote full per-column distributions to {output_dir}")


if __name__ == "__main__":
    main()
