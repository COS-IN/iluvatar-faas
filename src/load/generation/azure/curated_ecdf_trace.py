from dataset import join_day_one, ecdf, ecdf_trace_row, save_ecdf_plaintext, write_trace
from trace_analyze import run_trace_csv
import csv
import os
import random
import argparse
import multiprocessing as mp
import numpy as np

"""
Use ECDFs to generate a trace from a specified number of functions from a curated pool,
and save the plaintext ECDF CSVs for inspection/reuse.
"""

FUNCTIONS = [
    "0a0fb019e32b06095378171cc091223d3456c87badd55156f93a668e919cfca7",
    "1d6068092b0b3d0ff9e214242ac2678bd147313b03b1ae641eca88286c8ebbf3",
    "3ef5de7d89a7336bcbf7273c387b4094cafa203cd618440d8ca2adeac8e21c75",
    "9cfbc77f8131488e0261499dde8c0bb67a6c8460b28230918bd06ba63695afdc",
    "45ce273e28e1910770ead3770647a92b058206cc91c5574ee10afa1cc158086d",
    "33429bc85e5fc1a07053b627f7055c0d37300da4db44aaa857299627ac3e9b5c",
    "a9783835cbd68a2e234cf861799cf840df9ce4055cca238f04978125c187a0cc",
    "ce5f8cab397532fec35076960d07b43868222da16d5c3e67fef1d2b7e11b26c6",
    "db8aebcc4103b79b973d3cdb82c0eb8eedbdad9c08773beb51d09fa40479e8b9",
    "e81ba93f8513b173c53d51521c4569f0c5e160c2dc9ed7fd2cefddcb81dc4d76",
    "771db0dde8fb0d2121086b7c686f564444a6ed2a9aec805b9a4849a7d5cd425f",
    "f282dab639947c11df7328899c9c0dabbf532af1e22e97eca695a532554813f0",
    "d74c3a3cb196fe5568444924a2f27abe1383c4eafa12a5f801e883779f899782",
    "bc03a348453e61b1e27057ded9672d3e3903d8c0eb64b927cb4580e36ac3a962",
]


def main():
    argparser = argparse.ArgumentParser(description=__doc__)
    argparser.add_argument("--out-folder", "-o", help="The folder to store the output csv files into", required=True)
    argparser.add_argument("--data-path", "-d", help="The folder where the azure dataset has been downloaded to", required=True)
    argparser.add_argument("--force", "-f", action="store_true", help="Overwrite an existing trace and rebuild joined dataset cache")
    argparser.add_argument("--num-funcs", "-n", type=int, help="Number of functions to sample for the trace (max 14)", required=True)
    argparser.add_argument("--duration", type=int, help="The length in minutes of the trace", default=60)
    argparser.add_argument("--scale", "-s", type=float, help="Scale IATs by this factor to adjust load (<1 increases load)", default=1.0)
    argparser.add_argument("--seed", type=int, default=42, help="Random seed for reproducible function selection and sampling")
    argparser.add_argument("--cdfs-dir", default=None, help="Directory to save plaintext ECDF CSVs (default: <out-folder>/cdfs)")
    argparser.add_argument("--save-all-cdfs", action="store_true", help="Save plaintext ECDFs for all 14 curated functions even if -n < 14")
    argparser.add_argument("--verbose", "-v", action="store_true", help="Enable debug printing")
    args = argparser.parse_args()

    if args.num_funcs < 1 or args.num_funcs > len(FUNCTIONS):
        argparser.error(f"--num-funcs must be between 1 and {len(FUNCTIONS)}")

    dataset = join_day_one(args.data_path, args.force, debug=args.verbose)

    os.makedirs(args.out_folder, exist_ok=True)
    cdfs_dir = args.cdfs_dir or os.path.join(args.out_folder, "cdfs")
    metadata_save_pth = os.path.join(args.out_folder, "metadata-chosen-ecdf.csv")
    trace_save_pth = os.path.join(args.out_folder, "chosen-ecdf.csv")

    rng = random.Random(args.seed)
    chosen_funcs = rng.sample(FUNCTIONS, args.num_funcs)
    cdf_funcs = FUNCTIONS if args.save_all_cdfs else chosen_funcs

    # Compute and save plaintext ECDFs
    summary_rows = []
    cached_ecdfs = {}
    for func in cdf_funcs:
        rows = dataset[dataset["HashFunction"] == func]
        if rows.empty:
            print(f"WARNING: curated function {func} not found in joined Day 1 dataset; skipping")
            continue
        row = rows.iloc[0]
        xs, ys, iats = ecdf(func, row)
        cached_ecdfs[func] = (xs, ys, iats)
        meta = {
            "total_invocations": int(row["total_invocations"]),
            "cold_dur_ms": int(row["Maximum"]),
            "warm_dur_ms": int(row["percentile_Average_25"]),
            "mem_mb": int(row["divvied"]),
            "mean_iat_ms": f"{float(row['IAT_mean']):.3f}",
            "std_iat_ms": f"{float(row['IAT_std']):.3f}",
            "p50_iat_ms": f"{float(np.percentile(iats, 50)):.3f}",
            "p95_iat_ms": f"{float(np.percentile(iats, 95)):.3f}",
            "p99_iat_ms": f"{float(np.percentile(iats, 99)):.3f}",
        }
        cdf_path, n_pts = save_ecdf_plaintext(cdfs_dir, func, xs, ys, meta=meta)
        summary_rows.append({
            "func_short": func[:10],
            "func_hash": func,
            "cdf_file": os.path.basename(cdf_path),
            "cdf_points": n_pts,
            **meta,
        })

    if summary_rows:
        os.makedirs(cdfs_dir, exist_ok=True)
        summary_path = os.path.join(cdfs_dir, "cdfs_summary.csv")
        with open(summary_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
            writer.writeheader()
            writer.writerows(summary_rows)
        print(f"Saved {len(summary_rows)} plaintext ECDFs to {cdfs_dir} (summary: {summary_path})")

    if not (os.path.exists(metadata_save_pth) and os.path.exists(trace_save_pth)) or args.force:
        map_args = []
        for idx, func in enumerate(chosen_funcs):
            if func not in cached_ecdfs:
                continue
            row = dataset[dataset["HashFunction"] == func].iloc[0].to_dict()
            row["ecdf_xs"], row["ecdf_ys"], _ = cached_ecdfs[func]
            map_args.append((func[:10], row, args.duration, args.scale, args.seed + idx))

        with mp.Pool() as pool:
            ret = pool.starmap(ecdf_trace_row, map_args)

        trace = []
        function_metadata = []
        for traced_row, (func_name, cold_dur, warm_dur, mem, mean_iat) in ret:
            trace += traced_row
            function_metadata.append((func_name, cold_dur, warm_dur, mem, mean_iat))

        out_trace = sorted(trace, key=lambda x: x[1])
        write_trace(out_trace, function_metadata, trace_save_pth, metadata_save_pth)

        print(f"done {trace_save_pth} ({len(out_trace)} invocations, {len(function_metadata)} functions)")
        print("warm_pct, max_mem, max_running, mean_running, running_75th, running_90th")
        print(*run_trace_csv(trace_save_pth, 0.80, metadata_save_pth))


if __name__ == "__main__":
    main()
