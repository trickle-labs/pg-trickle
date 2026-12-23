#!/usr/bin/env python3
"""
criterion_regression_check.py — Criterion performance regression gate.

Walks the target/criterion/ directory tree and compares each benchmark's
"base" (saved baseline) and "new" (most recent run) estimate files.

Exits with code 1 if any benchmark mean increases by more than the threshold
and the absolute increase meets the configured materiality floor.

Environment variables:
  CRITERION_DIR                 Path to Criterion output dir (default: target/criterion)
  PGT_BENCH_REGRESSION_THRESHOLD  Regression threshold as a fraction (default: 0.10 = 10%)

Usage:
  python3 scripts/criterion_regression_check.py [--threshold 0.10] [--dir target/criterion]
"""

import argparse
import hashlib
import json
import math
import os
import statistics
import sys
from pathlib import Path


def load_estimate(path: Path) -> float | None:
    """Return the mean estimate (ns) from a Criterion estimates.json file."""
    try:
        with open(path) as f:
            data = json.load(f)
        mean = data["mean"]
        estimate = mean.get("estimate", mean.get("point_estimate"))
        value = float(estimate) if estimate is not None and not isinstance(estimate, bool) else None
        return value if value is not None and math.isfinite(value) and value > 0 else None
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError, json.JSONDecodeError, OSError):
        return None


def find_bench_pairs(criterion_dir: Path, baseline_name: str | None = None) -> list[tuple[str, float, float]]:
    """
    Return all (bench_label, base_ns, new_ns) triples where both base and
    new estimate files exist below criterion_dir.

    Criterion layout:
      <criterion_dir>/<group>/<bench>/base/estimates.json  ← saved baseline
      <criterion_dir>/<group>/<bench>/new/estimates.json   ← latest run
    """
    results: list[tuple[str, float, float]] = []

    for new_file in sorted(criterion_dir.rglob("new/estimates.json")):
        bench_dir = new_file.parent.parent
        base_file = bench_dir / baseline_name / "estimates.json" if baseline_name else bench_dir / "base" / "estimates.json"
        if baseline_name is None and not base_file.exists():
            # Criterion --save-baseline <name> stores under <name>/ not base/
            base_file = bench_dir / "main" / "estimates.json"
        if not base_file.exists():
            raise ValueError(f"missing baseline estimates for {new_file}")

        # Derive a human-readable label from the path components
        parts = new_file.parts
        # Find the criterion_dir prefix length and take the relevant suffix
        try:
            idx = parts.index(criterion_dir.parts[-1])
            label_parts = parts[idx + 1 : -2]  # strip criterion_dir + "new/estimates.json"
        except ValueError:
            label_parts = parts[:-2]
        label = "/".join(label_parts)

        base_ns = load_estimate(base_file)
        new_ns = load_estimate(new_file)
        if base_ns is None or new_ns is None:
            raise ValueError(f"malformed or non-positive baseline/candidate estimates for {label}")

        results.append((label, base_ns, new_ns))

    return results


def format_ns(ns: float) -> str:
    """Format nanoseconds into a human-readable string."""
    if ns < 1_000:
        return f"{ns:.1f} ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.2f} µs"
    if ns < 1_000_000_000:
        return f"{ns / 1_000_000:.2f} ms"
    return f"{ns / 1_000_000_000:.3f} s"


def is_material_regression(base_ns: float, new_ns: float, threshold: float, minimum_delta_ns: float) -> bool:
    return new_ns - base_ns >= minimum_delta_ns and (new_ns - base_ns) / base_ns > threshold


PAIRED_ORDER = ("candidate", "baseline", "baseline", "candidate", "candidate", "baseline")
PAIRED_ORDER_STRATEGY = "seeded-balanced-pair-orientation-sha256-v2"


def paired_order_seed(run_id: str | None, shard_id: str) -> int:
    identity = f"pg-trickle-criterion-order-v1\0{run_id or 'local'}\0{shard_id}".encode("utf-8")
    return int.from_bytes(hashlib.sha256(identity).digest()[:8], "big")


def paired_order_for_seed(seed: int) -> tuple[str, ...]:
    if type(seed) is not int or seed < 0 or seed >= 2**64:
        raise ValueError("Criterion execution-order seed must be an unsigned 64-bit integer")
    orientations = ((0, 0, 1), (0, 1, 0), (1, 0, 0), (1, 1, 0), (1, 0, 1), (0, 1, 1))
    return tuple(
        side
        for candidate_first in orientations[seed % len(orientations)]
        for side in (("candidate", "baseline") if candidate_first else ("baseline", "candidate"))
    )


def compare_paired_estimates(
    samples: list[dict],
    *,
    threshold: float = 0.10,
    minimum_delta_ns: float = 250.0,
    execution_order: tuple[str, ...] = PAIRED_ORDER,
) -> dict:
    """Compare three predetermined adjacent baseline/candidate pairs; retain every sample."""
    result = {
        "status": "invalid_measurement",
        "paired_repetitions": 3,
        "execution_order": list(execution_order) if isinstance(execution_order, (list, tuple)) else [],
        "aggregation": "median_of_three_adjacent_pair_deltas_and_relative_changes",
        "threshold_fraction": threshold,
        "minimum_absolute_delta_ns": minimum_delta_ns,
        "benchmarks": [],
        "candidate_only_benchmarks": [],
        "diagnostic_warnings": [],
        "errors": [],
    }
    if (
        not isinstance(execution_order, (list, tuple))
        or len(execution_order) != len(PAIRED_ORDER)
        or any(side not in ("baseline", "candidate") for side in execution_order)
        or any(
            execution_order[index] == execution_order[index + 1]
            for index in (0, 2, 4)
        )
    ):
        result["errors"].append("execution order must contain three adjacent baseline/candidate pairs")
        return result
    if len(samples) != len(execution_order):
        result["errors"].append(f"expected 6 ordered measurements, got {len(samples)}")
        return result

    for index, (sample, side) in enumerate(zip(samples, execution_order, strict=True), start=1):
        if not isinstance(sample, dict) or sample.get("side") != side:
            result["errors"].append(f"measurement {index} must be the {side} side of the fixed order")
            return result
        estimates = sample.get("estimates")
        if not isinstance(estimates, dict) or not estimates:
            result["errors"].append(f"measurement {index} has no benchmark estimates")
            return result
        for label, estimate in estimates.items():
            try:
                estimate_value = float(estimate)
            except (TypeError, ValueError, OverflowError):
                estimate_value = math.nan
            if (
                not isinstance(label, str)
                or not label
                or isinstance(estimate, bool)
                or not isinstance(estimate, (int, float))
                or not math.isfinite(estimate_value)
                or estimate_value <= 0
            ):
                result["errors"].append(f"measurement {index} has a malformed estimate for {label!r}")
                return result
            estimates[label] = estimate_value

    baseline_samples = [sample["estimates"] for sample in samples if sample["side"] == "baseline"]
    candidate_samples = [sample["estimates"] for sample in samples if sample["side"] == "candidate"]
    baseline_labels = set(baseline_samples[0])
    candidate_labels = set(candidate_samples[0])
    if any(set(sample) != baseline_labels for sample in baseline_samples[1:]):
        result["errors"].append("baseline benchmark inventory changed between repetitions")
    if any(set(sample) != candidate_labels for sample in candidate_samples[1:]):
        result["errors"].append("candidate benchmark inventory changed between repetitions")
    if not baseline_labels <= candidate_labels:
        result["errors"].append(
            f"candidate omitted baseline benchmarks: {sorted(baseline_labels - candidate_labels)}"
        )
    if result["errors"]:
        return result

    result["candidate_only_benchmarks"] = sorted(candidate_labels - baseline_labels)
    for label in sorted(baseline_labels):
        pairs = []
        pair_positions = []
        for pair_start in (0, 2, 4):
            pair = execution_order[pair_start : pair_start + 2]
            pair_positions.append(
                (
                    pair_start + pair.index("candidate"),
                    pair_start + pair.index("baseline"),
                )
            )
        for pair_number, (candidate_position, baseline_position) in enumerate(pair_positions, start=1):
            candidate_ns = samples[candidate_position]["estimates"][label]
            baseline_ns = samples[baseline_position]["estimates"][label]
            delta_ns = candidate_ns - baseline_ns
            regression_pct = (delta_ns / baseline_ns) * 100
            if not math.isfinite(delta_ns) or not math.isfinite(regression_pct):
                result["errors"].append(f"benchmark {label!r} has an overflowing paired comparison")
                result["benchmarks"] = []
                return result
            pairs.append(
                {
                    "pair": pair_number,
                    "baseline_order": baseline_position + 1,
                    "candidate_order": candidate_position + 1,
                    "baseline_ns": baseline_ns,
                    "candidate_ns": candidate_ns,
                    "delta_ns": delta_ns,
                    "regression_pct": regression_pct,
                    "material_regression": delta_ns >= minimum_delta_ns and regression_pct > threshold * 100,
                }
            )

        median_delta_ns = statistics.median(pair["delta_ns"] for pair in pairs)
        median_regression_pct = statistics.median(pair["regression_pct"] for pair in pairs)
        pair_regressions = sum(pair["material_regression"] for pair in pairs)
        if median_delta_ns >= minimum_delta_ns and median_regression_pct > threshold * 100:
            status = "regression"
        else:
            status = "pass"
        if pair_regressions and status == "pass":
            result["diagnostic_warnings"].append(
                {
                    "code": "material_pair_outliers_below_median_gate",
                    "benchmark": label,
                    "pairs": [pair["pair"] for pair in pairs if pair["material_regression"]],
                }
            )
        result["benchmarks"].append(
            {
                "label": label,
                "status": status,
                "baseline_ns": statistics.median(pair["baseline_ns"] for pair in pairs),
                "candidate_ns": statistics.median(pair["candidate_ns"] for pair in pairs),
                "delta_ns": median_delta_ns,
                "regression_pct": median_regression_pct,
                "median_delta_ns": median_delta_ns,
                "median_regression_pct": median_regression_pct,
                "material_regression_pairs": pair_regressions,
                "pairs": pairs,
            }
        )

    statuses = {benchmark["status"] for benchmark in result["benchmarks"]}
    result["compared_benchmarks"] = len(result["benchmarks"])
    if "regression" in statuses:
        result["status"] = "regression"
    else:
        result["status"] = "pass"
    return result


def self_check() -> None:
    def samples(candidate_values: tuple[float, float, float]) -> list[dict]:
        order = PAIRED_ORDER
        candidate_index = 0
        result = []
        for side in order:
            if side == "candidate":
                estimate = candidate_values[candidate_index]
                candidate_index += 1
            else:
                estimate = 2_000.0
            result.append({"side": side, "estimates": {"case": estimate}})
        return result

    assert compare_paired_estimates(samples((2_000, 2_000, 2_000)))["status"] == "pass"
    assert compare_paired_estimates(samples((2_250, 2_250, 2_250)))["status"] == "regression"
    assert compare_paired_estimates(samples((2_200, 2_200, 2_200)))["status"] == "pass"
    outlier = compare_paired_estimates(samples((2_301, 2_000, 2_000)))
    assert outlier["status"] == "pass"
    assert len(outlier["diagnostic_warnings"]) == 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Criterion regression gate")
    parser.add_argument(
        "--threshold",
        type=float,
        default=float(os.environ.get("PGT_BENCH_REGRESSION_THRESHOLD", "0.10")),
        help="Regression threshold as a fraction (default: 0.10 = 10%%)",
    )
    parser.add_argument(
        "--minimum-delta-ns",
        type=float,
        default=0.0,
        help="Ignore percentage regressions smaller than this absolute increase in ns",
    )
    parser.add_argument(
        "--dir",
        type=Path,
        default=Path(os.environ.get("CRITERION_DIR", "target/criterion")),
        help="Path to Criterion output directory",
    )
    parser.add_argument("--baseline", help="Criterion baseline name to compare with the latest run")
    parser.add_argument("--require-pairs", action="store_true", help="Fail if there are no comparable benchmarks")
    parser.add_argument("--json-output", type=Path, help="Write machine-readable comparison results")
    parser.add_argument("--self-check", action="store_true", help="Exercise A/A and deliberate regression controls")
    args = parser.parse_args()

    if args.self_check:
        self_check()
        print("Criterion A/A and injected regression controls passed")
        return 0

    criterion_dir: Path = args.dir
    threshold: float = args.threshold
    minimum_delta_ns: float = args.minimum_delta_ns
    if minimum_delta_ns < 0:
        parser.error("--minimum-delta-ns must be non-negative")

    if not criterion_dir.is_dir():
        print(f"ERROR: Criterion output dir not found: {criterion_dir}")
        return 1

    try:
        pairs = find_bench_pairs(criterion_dir, args.baseline)
    except ValueError as error:
        print(f"ERROR: {error}")
        return 1
    if not pairs:
        print("ERROR: no baseline/new pairs found — refusing an unmeasured pass")
        print(f"  (Searched: {criterion_dir})")
        return 1

    regressions: list[tuple[str, float, float, float]] = []
    subfloor_regressions: list[tuple[str, float, float, float]] = []
    improvements: list[tuple[str, float, float, float]] = []
    neutral: list[tuple[str, float, float, float]] = []

    for label, base_ns, new_ns in pairs:
        change = (new_ns - base_ns) / base_ns  # positive = slower
        if is_material_regression(base_ns, new_ns, threshold, minimum_delta_ns):
            regressions.append((label, base_ns, new_ns, change))
        elif change > threshold:
            subfloor_regressions.append((label, base_ns, new_ns, change))
        elif change < -threshold:
            improvements.append((label, base_ns, new_ns, change))
        else:
            neutral.append((label, base_ns, new_ns, change))

    comparisons = [
        {
            "label": label,
            "baseline_ns": baseline,
            "candidate_ns": candidate,
            "delta_ns": candidate - baseline,
            "regression_pct": (candidate / baseline - 1) * 100,
        }
        for label, baseline, candidate in pairs
    ]
    material_changes = [
        item["regression_pct"] for item in comparisons if item["delta_ns"] >= minimum_delta_ns
    ]
    if args.json_output:
        args.json_output.parent.mkdir(parents=True, exist_ok=True)
        args.json_output.write_text(
            json.dumps(
                {
                    "kind": "criterion",
                    "baseline_version": args.baseline,
                    "compared_benchmarks": len(pairs),
                    "minimum_absolute_delta_ns": minimum_delta_ns,
                    "maximum_mean_regression_pct": max([0.0, *material_changes]),
                    "maximum_raw_mean_regression_pct": max(
                        [0.0, *(item["regression_pct"] for item in comparisons)]
                    ),
                    "subfloor_regressions": [
                        {
                            "label": label,
                            "baseline_ns": baseline,
                            "candidate_ns": candidate,
                            "delta_ns": candidate - baseline,
                            "regression_pct": change * 100,
                        }
                        for label, baseline, candidate, change in subfloor_regressions
                    ],
                    "benchmarks": comparisons,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    # ── Summary table ──────────────────────────────────────────────────────
    total = len(pairs)
    print(
        f"\nBenchmark regression check (threshold: {threshold * 100:.0f}%, "
        f"minimum absolute increase: {minimum_delta_ns:.1f} ns)"
    )
    print(f"Compared {total} benchmark(s) from {criterion_dir}\n")

    col_w = max((len(label) for label, *_ in pairs), default=20) + 2

    def row(label: str, base: float, new: float, pct: float) -> str:
        arrow = "▲" if pct > 0 else "▼" if pct < 0 else "="
        return (
            f"  {label:<{col_w}}  base={format_ns(base):>10}  "
            f"new={format_ns(new):>10}  {arrow} {pct * 100:+.1f}%"
        )

    if regressions:
        print("REGRESSIONS (slowdowns above threshold and materiality floor):")
        for item in regressions:
            print(row(*item))
        print()

    if subfloor_regressions:
        print("Below materiality floor (reported, not gated):")
        for item in subfloor_regressions:
            print(row(*item))
        print()

    if improvements:
        print("Improvements:")
        for item in improvements:
            print(row(*item))
        print()

    if neutral:
        print("Neutral (within threshold):")
        for item in neutral:
            print(row(*item))
        print()

    # ── GitHub Actions step summary ────────────────────────────────────────
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a") as f:
            f.write(f"## Benchmark Regression Check\n\n")
            f.write(f"Threshold: **{threshold * 100:.0f}%** &nbsp;|&nbsp; ")
            f.write(f"Minimum absolute increase: **{minimum_delta_ns:.1f} ns** &nbsp;|&nbsp; ")
            f.write(f"Compared: **{total}** benchmarks\n\n")

            if regressions:
                f.write("### ⚠️ Regressions\n\n")
                f.write("| Benchmark | Base | New | Change |\n")
                f.write("|-----------|------|-----|--------|\n")
                for label, base, new, pct in regressions:
                    f.write(
                        f"| `{label}` | {format_ns(base)} | {format_ns(new)} | "
                        f"🔴 **+{pct * 100:.1f}%** |\n"
                    )
                f.write("\n")
            if subfloor_regressions:
                f.write("### ℹ️ Below the materiality floor\n\n")
                f.write("| Benchmark | Base | New | Change |\n")
                f.write("|-----------|------|-----|--------|\n")
                for label, base, new, pct in subfloor_regressions:
                    f.write(
                        f"| `{label}` | {format_ns(base)} | {format_ns(new)} | "
                        f"+{pct * 100:.1f}% ({format_ns(new - base)}) |\n"
                    )
                f.write("\n")
            else:
                f.write("### ✅ No regressions detected\n\n")

            if improvements:
                f.write("### 🚀 Improvements\n\n")
                f.write("| Benchmark | Base | New | Change |\n")
                f.write("|-----------|------|-----|--------|\n")
                for label, base, new, pct in improvements:
                    f.write(
                        f"| `{label}` | {format_ns(base)} | {format_ns(new)} | "
                        f"🟢 {pct * 100:.1f}% |\n"
                    )
                f.write("\n")

    if regressions:
        print(
            f"ERROR: {len(regressions)} regression(s) detected "
            f"(threshold: {threshold * 100:.0f}%)"
        )
        return 1

    print(
        f"OK: all {total} benchmark(s) within threshold ({threshold * 100:.0f}%) "
        f"or below the {minimum_delta_ns:.1f} ns floor"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
