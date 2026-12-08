#!/usr/bin/env python3
"""Correlation and regression analysis for features-per-invocation CSVs.

The sole target is ``target_function_execution_ms``. E2E and queue latency
columns are not accepted as targets. Numeric correlations use available
feature/target pairs; the multivariate ridge model imputes missing features
from the training median and evaluates on a chronological holdout.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
from scipy import stats


TARGET = "target_function_execution_ms"
CATEGORICAL = {"function_name", "assignment_policy", "assigned_domain_id", "was_cold", "sampled_cpu"}
IDENTIFIERS = {
    "run", "tid", "success", "assignment_timestamp", "sample_timestamp",
    "sampled_fqdn", "sample_fqdn", "enq_latency_hist", "wc_enq_latency_hist",
}


def number(value: Any) -> float:
    """Parse numeric CSV cells and booleans; invalid or missing values become NaN."""
    if value is None or str(value).strip() == "":
        return math.nan
    text = str(value).strip().lower()
    if text == "true":
        return 1.0
    if text == "false":
        return 0.0
    try:
        result = float(text)
        return result if math.isfinite(result) else math.nan
    except ValueError:
        return math.nan


def load_dataset(path: Path, warm_only: bool) -> tuple[list[dict[str, str]], np.ndarray]:
    with path.open(newline="", errors="replace") as stream:
        rows = list(csv.DictReader(stream))
    if not rows or TARGET not in rows[0]:
        raise ValueError(f"{path} must contain the explicit target column {TARGET!r}")
    usable = []
    targets = []
    for row in rows:
        if row.get("success", "true").strip().lower() == "false":
            continue
        if warm_only and row.get("was_cold", "false").strip().lower() == "true":
            continue
        y = number(row.get(TARGET))
        if math.isfinite(y):
            usable.append(row)
            targets.append(y)
    if len(usable) < 10:
        raise ValueError(f"only {len(usable)} usable invocation rows")
    return usable, np.asarray(targets, dtype=float)


def feature_vectors(rows: list[dict[str, str]], min_pairs: int) -> dict[str, np.ndarray]:
    vectors: dict[str, np.ndarray] = {}
    columns = rows[0].keys()
    for column in columns:
        if column == TARGET or column in IDENTIFIERS:
            continue
        if column in CATEGORICAL:
            values = [row.get(column, "") for row in rows]
            levels = sorted({value for value in values if value != ""})
            if len(levels) < 2 or len(levels) > 32:
                continue
            for level in levels[1:]:
                vector = np.asarray([1.0 if value == level else 0.0 if value else math.nan for value in values])
                if np.isfinite(vector).sum() >= min_pairs and np.nanstd(vector) > 0:
                    vectors[f"{column}={level}"] = vector
            continue

        vector = np.asarray([number(row.get(column)) for row in rows], dtype=float)
        valid = np.isfinite(vector)
        if int(valid.sum()) >= min_pairs and np.nanstd(vector) > 0:
            vectors[column] = vector
    return vectors


def bh_qvalues(pvalues: list[float]) -> list[float]:
    """Benjamini-Hochberg false-discovery-rate adjusted p-values."""
    count = len(pvalues)
    order = sorted(range(count), key=pvalues.__getitem__)
    adjusted = [1.0] * count
    running = 1.0
    for reverse_index in range(count - 1, -1, -1):
        rank = reverse_index + 1
        original = order[reverse_index]
        running = min(running, pvalues[original] * count / rank)
        adjusted[original] = min(1.0, running)
    return adjusted


def correlations(vectors: dict[str, np.ndarray], target: np.ndarray,
                 min_pairs: int, cohort: str) -> list[dict[str, Any]]:
    results = []
    for name, vector in vectors.items():
        mask = np.isfinite(vector) & np.isfinite(target)
        n = int(mask.sum())
        if n < min_pairs:
            continue
        x, y = vector[mask], target[mask]
        if np.std(x) == 0 or np.std(y) == 0:
            continue
        pearson_r, pearson_p = stats.pearsonr(x, y)
        spearman_r, spearman_p = stats.spearmanr(x, y)
        fit = stats.linregress(x, y)
        results.append({
            "cohort": cohort,
            "feature": name,
            "n": n,
            "n_unique_feature_values": int(np.unique(x).size),
            "pearson_r": float(pearson_r),
            "pearson_p": float(pearson_p),
            "spearman_r": float(spearman_r),
            "spearman_p": float(spearman_p),
            "univariate_slope_ms_per_unit": float(fit.slope),
            "univariate_intercept_ms": float(fit.intercept),
            "univariate_r_squared": float(fit.rvalue ** 2),
            "slope_stderr": float(fit.stderr),
        })
    pearson_q = bh_qvalues([row["pearson_p"] for row in results])
    spearman_q = bh_qvalues([row["spearman_p"] for row in results])
    for row, p_q, s_q in zip(results, pearson_q, spearman_q):
        row["pearson_q"] = p_q
        row["spearman_q"] = s_q
    return sorted(results, key=lambda row: abs(row["pearson_r"]), reverse=True)


def chronological_split(rows: list[dict[str, str]]) -> tuple[np.ndarray, np.ndarray, str]:
    timestamps = [row.get("assignment_timestamp", "") for row in rows]
    parsed = []
    for index, value in enumerate(timestamps):
        try:
            parsed.append((index, value))
        except TypeError:
            pass
    # ISO timestamps sort lexically in chronological order, including fractional seconds.
    valid = [(index, value) for index, value in parsed if value]
    if len(valid) >= len(rows) * 0.8:
        order = np.asarray([index for index, _ in sorted(valid, key=lambda pair: pair[1])], dtype=int)
        split_at = max(2, min(len(order) - 1, int(len(order) * 0.8)))
        return order[:split_at], order[split_at:], "chronological assignment_timestamp (first 80% train, last 20% test)"
    order = np.arange(len(rows))
    split_at = max(2, min(len(order) - 1, int(len(order) * 0.8)))
    return order[:split_at], order[split_at:], "input row order (first 80% train, last 20% test)"


def ridge_holdout(rows: list[dict[str, str]], target: np.ndarray,
                  vectors: dict[str, np.ndarray], top_k: int, alpha: float,
                  min_pairs: int) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    train_index, test_index, split_description = chronological_split(rows)
    train_target = target[train_index]
    test_target = target[test_index]

    ranked = []
    for name, vector in vectors.items():
        train_values = vector[train_index]
        mask = np.isfinite(train_values)
        if int(mask.sum()) < min_pairs or np.std(train_values[mask]) == 0:
            continue
        corr = float(np.corrcoef(train_values[mask], train_target[mask])[0, 1])
        if math.isfinite(corr):
            ranked.append((abs(corr), name, vector))
    ranked.sort(reverse=True, key=lambda item: item[0])
    chosen = ranked[:top_k]
    if not chosen:
        raise ValueError("no varying features have enough training rows for regression")

    x_train_columns = []
    x_test_columns = []
    feature_names = []
    for _, name, vector in chosen:
        train_values = vector[train_index].copy()
        test_values = vector[test_index].copy()
        finite = np.isfinite(train_values)
        median = float(np.median(train_values[finite]))
        train_missing = ~finite
        test_missing = ~np.isfinite(test_values)
        train_values[train_missing] = median
        test_values[test_missing] = median
        mean = float(np.mean(train_values))
        scale = float(np.std(train_values))
        if scale == 0:
            continue
        x_train_columns.append((train_values - mean) / scale)
        x_test_columns.append((test_values - mean) / scale)
        feature_names.append(name)
        if train_missing.any() or test_missing.any():
            train_flag = train_missing.astype(float)
            test_flag = test_missing.astype(float)
            flag_mean = float(np.mean(train_flag))
            flag_scale = float(np.std(train_flag)) or 1.0
            x_train_columns.append((train_flag - flag_mean) / flag_scale)
            x_test_columns.append((test_missing.astype(float) - flag_mean) / flag_scale)
            feature_names.append(f"{name}__missing")

    x_train = np.column_stack(x_train_columns)
    x_test = np.column_stack(x_test_columns)
    y_mean = float(np.mean(train_target))
    centered_y = train_target - y_mean
    gram = x_train.T @ x_train
    coefficients = np.linalg.solve(gram + alpha * np.eye(gram.shape[0]), x_train.T @ centered_y)
    prediction = y_mean + x_test @ coefficients
    baseline = np.full_like(test_target, y_mean)
    errors = prediction - test_target
    residual = float(np.sum(errors ** 2))
    total = float(np.sum((test_target - np.mean(test_target)) ** 2))
    summary = {
        "target": TARGET,
        "target_units": "milliseconds",
        "split": split_description,
        "train_rows": int(len(train_index)),
        "test_rows": int(len(test_index)),
        "selected_features": int(len(chosen)),
        "model_columns_after_missing_indicators": int(len(feature_names)),
        "ridge_alpha": alpha,
        "test_mae_ms": float(np.mean(np.abs(errors))),
        "test_rmse_ms": float(np.sqrt(np.mean(errors ** 2))),
        "test_r_squared": 1.0 - residual / total if total else None,
        "mean_baseline_test_mae_ms": float(np.mean(np.abs(baseline - test_target))),
        "mean_baseline_test_rmse_ms": float(np.sqrt(np.mean((baseline - test_target) ** 2))),
        "mean_baseline_test_r_squared": 0.0,
        "top_features_selected_by_training_abs_pearson": [name for _, name, _ in chosen],
    }
    coefs = [
        {"feature": name, "standardized_ridge_coefficient_ms": float(coef), "abs_coefficient": abs(float(coef))}
        for name, coef in zip(feature_names, coefficients)
    ]
    return summary, sorted(coefs, key=lambda row: row["abs_coefficient"], reverse=True)


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_cohort(path: Path, output_dir: Path, cohort: str, min_pairs: int,
               top_k: int, alpha: float) -> tuple[list[dict[str, Any]], dict[str, Any], list[dict[str, Any]]]:
    rows, target = load_dataset(path, warm_only=(cohort == "warm"))
    vectors = feature_vectors(rows, min_pairs)
    corr = correlations(vectors, target, min_pairs, cohort)
    model, coefficients = ridge_holdout(rows, target, vectors, top_k, alpha, min_pairs)
    model["cohort"] = cohort
    for row in coefficients:
        row["cohort"] = cohort
    return corr, model, coefficients


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path, help="features-per-invocation CSV")
    parser.add_argument("--output-dir", type=Path, help="defaults to <dataset-stem>-regression-analysis")
    parser.add_argument("--cohort", choices=("both", "all", "warm"), default="both")
    parser.add_argument("--min-pairs", type=int, default=30, help="minimum pair count for correlation/model selection")
    parser.add_argument("--top-k", type=int, default=20, help="top training-correlation features for Ridge")
    parser.add_argument("--alpha", type=float, default=10.0, help="Ridge L2 regularization strength")
    args = parser.parse_args()
    if args.min_pairs < 3 or args.top_k < 1 or args.alpha < 0:
        parser.error("--min-pairs must be >=3, --top-k >=1, and --alpha >=0")
    path = args.dataset.expanduser().resolve()
    output_dir = (args.output_dir or path.with_name(path.stem + "-regression-analysis")).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    cohorts = ("all", "warm") if args.cohort == "both" else (args.cohort,)
    all_correlations: list[dict[str, Any]] = []
    all_coefficients: list[dict[str, Any]] = []
    summaries = []
    for cohort in cohorts:
        corr, model, coefficients = run_cohort(
            path, output_dir, cohort, args.min_pairs, args.top_k, args.alpha
        )
        all_correlations.extend(corr)
        all_coefficients.extend(coefficients)
        summaries.append(model)
        print(f"{cohort}: {model['train_rows']} train / {model['test_rows']} test rows")
        print(f"  best Pearson: {corr[0]['feature']} r={corr[0]['pearson_r']:.4f} n={corr[0]['n']}")
        spearman_top = max(corr, key=lambda row: abs(row["spearman_r"]))
        print(f"  best Spearman: {spearman_top['feature']} rho={spearman_top['spearman_r']:.4f} n={spearman_top['n']}")
        print(f"  Ridge test R²={model['test_r_squared']:.4f}, RMSE={model['test_rmse_ms']:.3f} ms; mean baseline RMSE={model['mean_baseline_test_rmse_ms']:.3f} ms")

    write_csv(output_dir / "feature_correlations.csv", all_correlations)
    write_csv(output_dir / "ridge_coefficients.csv", all_coefficients)
    summary = {
        "dataset": str(path),
        "target": TARGET,
        "target_definition": "code_duration_sec * 1000; function execution latency in milliseconds",
        "excluded_outcomes": ["E2E latency", "worker duration", "queue wait", "container startup"],
        "minimum_pair_count": args.min_pairs,
        "ridge_top_k": args.top_k,
        "ridge_alpha": args.alpha,
        "cohorts": summaries,
    }
    (output_dir / "model_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    lines = [
        "# Feature correlation and regression analysis", "",
        f"Dataset: `{path}`", "",
        f"Target: `{TARGET}` = `code_duration_sec * 1000` (function execution milliseconds).",
        "E2E, worker, queue, and startup latency are not predictors or targets in this analysis.",
        "Correlations are pairwise and report their own sample counts and distinct feature-value counts. Pearson/Spearman p-values assume independent pairs and are descriptive only: one-second perf/turbostat values repeat across many invocation rows. Ridge uses a chronological 80/20 holdout; missing predictors are median-imputed from training rows.",
    ]
    for cohort, model in zip(cohorts, summaries):
        subset = [row for row in all_correlations if row["cohort"] == cohort]
        lines.extend([
            "", f"## {cohort.title()} invocations", "",
            "| Rank | Feature | Pearson r | Spearman ρ | n | Distinct x | FDR q (Pearson) |", "|---:|---|---:|---:|---:|---:|---:|",
        ])
        for rank, row in enumerate(subset[:15], 1):
            lines.append(
                f"| {rank} | `{row['feature']}` | {row['pearson_r']:.4f} | "
                f"{row['spearman_r']:.4f} | {row['n']} | {row['n_unique_feature_values']} | {row['pearson_q']:.4g} |"
            )
        lines.extend([
            "", f"Ridge held-out R²: {model['test_r_squared']:.4f}; RMSE: "
            f"{model['test_rmse_ms']:.3f} ms; mean-baseline RMSE: "
            f"{model['mean_baseline_test_rmse_ms']:.3f} ms.",
            f"Split: {model['split']}. Selected top {model['selected_features']} training-set correlations.",
        ])
    (output_dir / "analysis.md").write_text("\n".join(lines) + "\n")
    print(f"Wrote correlation, regression, and report outputs to {output_dir}")


if __name__ == "__main__":
    main()
