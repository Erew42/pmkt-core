"""Run this repository's Criterion target and translate its per-iteration samples."""

from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from .report import Report, make_report, utc_now
from .runner import Result, summarize


class CriterionReport(Report, total=False):
    # Criterion builds the Rust crates in --source-root; core_build_info
    # describes the installed pmkt that ran this command. They can differ.
    criterion_source: dict[str, Any]


def source_provenance(report: Report) -> dict[str, Any]:
    """Name the measured source commit beside the installed core build."""
    installed = report["core_build_info"].get("commit")
    source = report["git_sha"]
    return {
        "source_root_commit": source,
        "source_root_dirty": report["dirty"],
        "installed_core_commit": installed,
        "matches_installed_core": source is not None and source == installed,
    }


def read_results(root: Path) -> list[Result]:
    results: list[Result] = []
    for path in sorted(root.rglob("new/estimates.json")):
        meta = json.loads(path.with_name("benchmark.json").read_text())
        sample = json.loads(path.with_name("sample.json").read_text())
        durations = [
            t / n / 1e9 for t, n in zip(sample["times"], sample["iters"], strict=True)
        ]
        work = meta["throughput"]
        unit, count = ("frames", work["Elements"]) if work else ("ops", 1)
        result = summarize(meta["full_id"], durations, count, unit)
        # Criterion aggregates many invocations per sample. Its confidence bounds
        # estimate uncertainty in the median; they are not latency percentiles.
        median = json.loads(path.read_text())["median"]["point_estimate"] / 1e9
        if not math.isfinite(median) or median <= 0:
            raise ValueError(f"{path}: invalid median")
        result["seconds"]["median"] = median
        result["throughput"] = count / median
        results.append(result)
    if not results:
        raise ValueError("Criterion produced no matching measurements")
    return results


def run_criterion(
    source_root: Path,
    case_filter: str,
    sample_size: int,
    warmup_seconds: float,
    measurement_seconds: float,
) -> CriterionReport:
    root = source_root.resolve()
    if not (root / "crates/pmkt-engine/benches/engine_bench.rs").is_file():
        raise ValueError("--source-root must point to a pmkt-core source checkout")
    if sample_size < 10 or not all(
        math.isfinite(t) and t > 0 for t in (warmup_seconds, measurement_seconds)
    ):
        raise ValueError(
            "Criterion needs at least 10 samples and positive finite timing budgets"
        )
    started = utc_now()
    with tempfile.TemporaryDirectory(prefix="pmkt-criterion-") as temp:
        env = {**os.environ, "CRITERION_HOME": temp}
        cmd = [
            "cargo",
            "bench",
            "--locked",
            "-p",
            "pmkt-engine",
            "--bench",
            "engine_bench",
            "--",
            "--sample-size",
            str(sample_size),
            "--warm-up-time",
            str(warmup_seconds),
            "--measurement-time",
            str(measurement_seconds),
            "--noplot",
        ]
        if case_filter:
            cmd.append(case_filter)
        subprocess.run(cmd, cwd=root, env=env, stdout=sys.stderr, check=True)
        results = read_results(Path(temp))
    report = make_report(
        suite="criterion",
        repo="pmkt-core",
        distribution="pmkt",
        package_file=root / "src/pmkt/__init__.py",
        dataset={"kind": "synthetic", "files": []},
        options={
            "sample_size": sample_size,
            "warmup_seconds": warmup_seconds,
            "measurement_seconds": measurement_seconds,
            "filter": case_filter,
        },
        cases=results,
        started_at_utc=started,
    )
    provenance = source_provenance(report)
    if not provenance["matches_installed_core"]:
        print(
            "warning: Criterion measured --source-root commit "
            f"{provenance['source_root_commit']}, but the installed pmkt build is "
            f"{provenance['installed_core_commit']}; criterion_source records both",
            file=sys.stderr,
        )
    return CriterionReport(**report, criterion_source=provenance)
