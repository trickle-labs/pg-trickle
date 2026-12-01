#!/usr/bin/env python3
"""Summarize completed Actions runs, DAG critical paths, and companion PR workflows."""

from __future__ import annotations

import argparse
import json
import math
import re
from datetime import datetime
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_WORKFLOWS_DIR = ROOT / ".github/workflows"


def minutes(start: str, end: str) -> float:
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds() / 60


def nearest_rank_p90(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(0.9 * len(ordered)) - 1)
    return round(ordered[index], 3)


def median(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return round(ordered[mid], 3)
    return round((ordered[mid - 1] + ordered[mid]) / 2, 3)


def parse_workflow_dag(workflow_path: Path) -> dict[str, dict[str, Any]]:
    """Extract job IDs, display names, and `needs` dependencies from workflow YAML."""
    lines = workflow_path.read_text(encoding="utf-8").splitlines()
    jobs: dict[str, dict[str, Any]] = {}
    in_jobs = False
    current_job: str | None = None
    in_needs_list = False

    for raw in lines:
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        stripped = raw.strip()
        if indent == 0:
            in_jobs = stripped == "jobs:"
            current_job = None
            in_needs_list = False
            continue
        if not in_jobs:
            continue
        if indent == 2 and stripped.endswith(":") and not stripped.startswith("-"):
            current_job = stripped[:-1].strip()
            jobs[current_job] = {"id": current_job, "name": current_job, "needs": []}
            in_needs_list = False
            continue
        if current_job is None:
            continue
        if indent == 4:
            in_needs_list = False
            if stripped.startswith("name:"):
                name = stripped[len("name:"):].strip().strip("'\"")
                jobs[current_job]["name"] = name
            elif stripped.startswith("needs:"):
                rest = stripped[len("needs:"):].strip()
                if rest.startswith("[") and rest.endswith("]"):
                    items = [item.strip().strip("'\"") for item in rest[1:-1].split(",") if item.strip()]
                    jobs[current_job]["needs"].extend(items)
                elif rest:
                    jobs[current_job]["needs"].append(rest.strip("'\""))
                else:
                    in_needs_list = True
        elif in_needs_list and indent >= 6 and stripped.startswith("- "):
            jobs[current_job]["needs"].append(stripped[2:].strip().strip("'\""))
        elif indent <= 4:
            in_needs_list = False
    return jobs


def _match_dag_job(job_name: str, dag: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    if not dag:
        return None
    if job_name in dag:
        return dag[job_name]
    for entry in dag.values():
        if entry["name"] == job_name:
            return entry
    # Match matrix-expanded job names such as "Light E2E tests (1/3)" against
    # workflow templates like "Light E2E tests (${{ matrix.shard_name }})".
    for entry in dag.values():
        template = entry["name"]
        if "${{" in template:
            pattern = "^" + re.escape(re.sub(r"\$\{\{.*?\}\}", "__VAR__", template)).replace("__VAR__", ".+") + "$"
            if re.match(pattern, job_name):
                return entry
    return None


def _resolve_workflow_dag(run: dict[str, Any], workflows_dir: Path | None) -> dict[str, dict[str, Any]]:
    if workflows_dir is None or not workflows_dir.is_dir():
        return {}
    path_hint = run.get("path")
    if isinstance(path_hint, str) and path_hint:
        candidate = workflows_dir / Path(path_hint).name
        if candidate.is_file():
            return parse_workflow_dag(candidate)
    run_name = run.get("name")
    if isinstance(run_name, str) and run_name:
        for path in sorted(workflows_dir.glob("*.yml")):
            for line in path.read_text(encoding="utf-8").splitlines():
                if line.startswith("name:"):
                    wf_name = line[len("name:"):].strip().strip("'\"")
                    if wf_name == run_name:
                        return parse_workflow_dag(path)
                    break
    return {}


def _job_timestamps(job: dict[str, Any]) -> tuple[datetime, datetime | None, datetime]:
    created = datetime.fromisoformat(job["created_at"])
    started = datetime.fromisoformat(job["started_at"]) if job.get("started_at") else None
    completed = datetime.fromisoformat(job["completed_at"])
    return created, started, completed


def _trace_critical_path(
    run_created: str,
    active_rows: list[dict[str, Any]],
    dag: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    if not active_rows:
        return [], "none"
    by_id: dict[str, list[dict[str, Any]]] = {}
    for row in active_rows:
        dag_entry = _match_dag_job(row["name"], dag)
        if dag_entry is not None:
            by_id.setdefault(dag_entry["id"], []).append(row)

    terminal = max(active_rows, key=lambda r: r["completed_at"])
    path: list[dict[str, Any]] = []
    visited: set[int] = set()
    current: dict[str, Any] | None = terminal
    mode = "workflow_dag" if dag else "inferred"

    while current is not None and id(current) not in visited:
        visited.add(id(current))
        path.append(current)
        dag_entry = _match_dag_job(current["name"], dag)
        predecessor: dict[str, Any] | None = None
        if dag_entry is not None and dag_entry["needs"]:
            candidates = [
                candidate
                for dep_id in dag_entry["needs"]
                for candidate in by_id.get(dep_id, [])
                if candidate["completed_at"] <= current["created_at"]
            ]
            if candidates:
                predecessor = max(candidates, key=lambda c: c["completed_at"])
        elif not dag:
            # Without an explicit DAG, pick the latest predecessor that completed
            # at or before this job became eligible/created.
            candidates = [
                candidate
                for candidate in active_rows
                if id(candidate) not in visited and candidate["completed_at"] <= current["created_at"]
            ]
            if candidates:
                predecessor = max(candidates, key=lambda c: c["completed_at"])
        current = predecessor

    path.reverse()
    summary_path = [
        {
            "name": row["name"],
            "result": row["result"],
            "dependency_delay_minutes": row["dependency_delay_minutes"],
            "orchestration_delay_minutes": row["orchestration_delay_minutes"],
            "runner_wait_minutes": row["creation_to_start_minutes"],
            "execution_minutes": row["execution_minutes"],
            "end_offset_minutes": row["end_offset_minutes"],
        }
        for row in path
    ]
    return summary_path, mode


def summarize(
    run: dict[str, Any],
    jobs: list[dict[str, Any]],
    *,
    workflows_dir: Path | None = None,
) -> dict[str, Any]:
    active = [job for job in jobs if job.get("conclusion") != "skipped"]
    skipped = [job["name"] for job in jobs if job.get("conclusion") == "skipped" and job.get("name")]
    if run.get("status") != "completed" or any(not job.get("completed_at") for job in active):
        raise ValueError("wait for a completed run; partial timings are not comparable")

    dag = _resolve_workflow_dag(run, workflows_dir)
    by_dag_id_completed: dict[str, list[str]] = {}
    for job in active:
        dag_entry = _match_dag_job(job["name"], dag)
        if dag_entry is not None:
            by_dag_id_completed.setdefault(dag_entry["id"], []).append(job["completed_at"])

    rows: list[dict[str, Any]] = []
    runner_minutes_by_label: dict[str, float] = {}
    failed_steps: list[dict[str, Any]] = []

    for job in active:
        dag_entry = _match_dag_job(job["name"], dag)
        eligible_at = run["created_at"]
        if dag_entry is not None and dag_entry["needs"]:
            dep_completions = [
                max(by_dag_id_completed[dep_id])
                for dep_id in dag_entry["needs"]
                if by_dag_id_completed.get(dep_id)
            ]
            if dep_completions:
                eligible_at = max(dep_completions)

        started_at = job.get("started_at")
        runner_wait = round(minutes(job["created_at"], started_at), 3) if started_at else None
        exec_mins = round(minutes(started_at, job["completed_at"]), 3) if started_at else 0.0
        labels = list(job.get("labels") or [])
        label_key = ",".join(labels) if labels else "unknown"
        runner_minutes_by_label[label_key] = round(runner_minutes_by_label.get(label_key, 0.0) + exec_mins, 3)

        steps = [
            {
                "name": step["name"],
                "result": step["conclusion"],
                "started_at": step["started_at"],
                "completed_at": step["completed_at"],
                "execution_minutes": round(minutes(step["started_at"], step["completed_at"]), 3),
            }
            for step in job.get("steps", [])
            if step.get("started_at") and step.get("completed_at") and step.get("conclusion") != "skipped"
        ]
        for step in steps:
            if step["result"] == "failure":
                failed_steps.append(
                    {
                        "job": job["name"],
                        "step": step["name"],
                        "completed_at": step["completed_at"],
                        "minutes_from_run_created": round(minutes(run["created_at"], step["completed_at"]), 3),
                    }
                )

        rows.append(
            {
                "name": job["name"],
                "result": job["conclusion"],
                "labels": labels,
                "created_at": job["created_at"],
                "eligible_at": eligible_at,
                "started_at": started_at,
                "completed_at": job["completed_at"],
                "dependency_delay_minutes": round(minutes(run["created_at"], eligible_at), 3),
                # Job creation follows dependency completion in Actions. This is elapsed
                # orchestration time, not a sum of dependency or runner execution times.
                "release_delay_minutes": round(minutes(run["created_at"], job["created_at"]), 3),
                "orchestration_delay_minutes": round(max(0.0, minutes(eligible_at, job["created_at"])), 3),
                "creation_to_start_minutes": runner_wait,
                "execution_minutes": exec_mins,
                "end_offset_minutes": round(minutes(run["created_at"], job["completed_at"]), 3),
                "steps": steps,
            }
        )

    end = max((job["completed_at"] for job in active), default=run["created_at"])
    wall = round(minutes(run["created_at"], end), 3)
    first_failure = (
        min(failed_steps, key=lambda item: item["completed_at"]) if failed_steps else None
    )
    critical_path, critical_path_source = _trace_critical_path(run["created_at"], rows, dag)
    cp_orch = round(sum(node["orchestration_delay_minutes"] for node in critical_path), 3)
    cp_wait = round(sum(node["runner_wait_minutes"] or 0.0 for node in critical_path), 3)
    cp_exec = round(sum(node["execution_minutes"] for node in critical_path), 3)

    failed_jobs = [row["name"] for row in rows if row["result"] == "failure"]
    cancelled_jobs = [row["name"] for row in rows if row["result"] == "cancelled"]
    wasted_minutes = round(
        sum(
            row["execution_minutes"]
            for row in rows
            if run.get("conclusion") != "success" or row["result"] in {"failure", "cancelled"}
        ),
        3,
    )

    return {
        "id": run.get("id"),
        "name": run.get("name"),
        "url": run["html_url"],
        "sha": run["head_sha"],
        "event": run["event"],
        "created_at": run["created_at"],
        "completed_at": end,
        "conclusion": run.get("conclusion"),
        "attempt": run.get("run_attempt", 1),
        "wall_minutes": wall,
        "time_to_green_minutes": wall if run.get("conclusion") == "success" else None,
        "first_failed_step_minutes": first_failure["minutes_from_run_created"] if first_failure else None,
        "first_actionable_failure": first_failure,
        "active_jobs": len(rows),
        "skipped_jobs": len(skipped),
        "failed_jobs": failed_jobs,
        "cancelled_jobs": cancelled_jobs,
        "creation_to_start_minutes": round(
            sum(row["creation_to_start_minutes"] or 0.0 for row in rows), 3
        ),
        "execution_minutes": round(sum(row["execution_minutes"] for row in rows), 3),
        "wasted_runner_minutes": wasted_minutes,
        "runner_minutes_by_label": runner_minutes_by_label,
        "critical_path_source": critical_path_source,
        "critical_path_breakdown": {
            "orchestration_delay_minutes": cp_orch,
            "runner_wait_minutes": cp_wait,
            "execution_minutes": cp_exec,
            "wall_minutes": wall,
        },
        "critical_path": critical_path,
        "jobs": rows,
    }


def summarize_pr(
    runs_with_jobs: list[tuple[dict[str, Any], list[dict[str, Any]]]],
    *,
    cohort: str | None = None,
    workflows_dir: Path | None = None,
) -> dict[str, Any]:
    """Aggregate CI and all companion workflows for one PR commit SHA."""
    if not runs_with_jobs:
        raise ValueError("at least one workflow run is required")

    shas = {run["head_sha"] for run, _ in runs_with_jobs}
    if len(shas) != 1:
        raise ValueError(f"PR summary requires runs from one commit SHA, found {sorted(shas)}")
    sha = next(iter(shas))

    workflows: list[dict[str, Any]] = []
    skipped_workflows: list[dict[str, Any]] = []
    earliest_created: str | None = None
    latest_completed: str | None = None
    total_runner_by_label: dict[str, float] = {}
    first_failure: dict[str, Any] | None = None

    for run, jobs in runs_with_jobs:
        if run.get("conclusion") == "skipped" and not [j for j in jobs if j.get("conclusion") != "skipped"]:
            skipped_workflows.append({"id": run.get("id"), "name": run.get("name"), "url": run.get("html_url")})
            continue
        summary = summarize(run, jobs, workflows_dir=workflows_dir)
        workflows.append(summary)
        if earliest_created is None or summary["created_at"] < earliest_created:
            earliest_created = summary["created_at"]
        if latest_completed is None or summary["completed_at"] > latest_completed:
            latest_completed = summary["completed_at"]
        for label, mins in summary["runner_minutes_by_label"].items():
            total_runner_by_label[label] = round(total_runner_by_label.get(label, 0.0) + mins, 3)
        failure = summary["first_actionable_failure"]
        if failure is not None:
            candidate = {
                "workflow": summary["name"],
                **failure,
            }
            if first_failure is None or candidate["completed_at"] < first_failure["completed_at"]:
                first_failure = candidate

    pr_wall = (
        round(minutes(earliest_created, latest_completed), 3)
        if earliest_created and latest_completed
        else 0.0
    )
    if first_failure is not None and earliest_created is not None:
        first_failure["minutes_from_pr_start"] = round(minutes(earliest_created, first_failure["completed_at"]), 3)

    ci_runs = [w for w in workflows if w.get("name") == "CI"]
    ci_wall = max((w["wall_minutes"] for w in ci_runs), default=None)
    ci_exec = round(sum(w["execution_minutes"] for w in ci_runs), 3)
    total_exec = round(sum(w["execution_minutes"] for w in workflows), 3)
    companion_exec = round(total_exec - ci_exec, 3)
    all_green = bool(workflows) and all(w["conclusion"] == "success" for w in workflows)

    return {
        "sha": sha,
        "cohort": cohort,
        "workflows_active": len(workflows),
        "workflows_skipped": len(skipped_workflows),
        "all_workflows_green": all_green,
        "ci_wall_minutes": ci_wall,
        "pr_wall_minutes": pr_wall,
        "total_active_jobs": sum(w["active_jobs"] for w in workflows),
        "total_runner_minutes": total_exec,
        "ci_runner_minutes": ci_exec,
        "companion_runner_minutes": companion_exec,
        "wasted_runner_minutes": round(sum(w["wasted_runner_minutes"] for w in workflows), 3),
        "summed_runner_wait_minutes": round(sum(w["creation_to_start_minutes"] for w in workflows), 3),
        "runner_minutes_by_label": total_runner_by_label,
        "first_actionable_failure": first_failure,
        "workflows": [
            {
                "id": w["id"],
                "name": w["name"],
                "url": w["url"],
                "conclusion": w["conclusion"],
                "wall_minutes": w["wall_minutes"],
                "execution_minutes": w["execution_minutes"],
                "summed_runner_wait_minutes": w["creation_to_start_minutes"],
                "active_jobs": w["active_jobs"],
                "critical_path_breakdown": w["critical_path_breakdown"],
                "critical_path": w["critical_path"],
                "first_failed_step_minutes": w["first_failed_step_minutes"],
            }
            for w in sorted(workflows, key=lambda item: str(item.get("name") or ""))
        ],
        "skipped_workflows": skipped_workflows,
    }


def summarize_cohort(pr_summaries: list[dict[str, Any]], *, cohort: str | None = None) -> dict[str, Any]:
    """Compute cohort median/p90 across all attempts, preserving failures/cancellations."""
    ci_walls = [p["ci_wall_minutes"] for p in pr_summaries if p["ci_wall_minutes"] is not None]
    pr_walls = [p["pr_wall_minutes"] for p in pr_summaries]
    green_walls = [p["pr_wall_minutes"] for p in pr_summaries if p["all_workflows_green"]]
    runner_mins = [p["total_runner_minutes"] for p in pr_summaries]
    waits = [p["summed_runner_wait_minutes"] for p in pr_summaries]
    failures = [
        p["first_actionable_failure"]["minutes_from_pr_start"]
        for p in pr_summaries
        if p.get("first_actionable_failure") and "minutes_from_pr_start" in p["first_actionable_failure"]
    ]
    return {
        "cohort": cohort,
        "samples": len(pr_summaries),
        "all_green_samples": sum(1 for p in pr_summaries if p["all_workflows_green"]),
        "failed_or_cancelled_samples": sum(1 for p in pr_summaries if not p["all_workflows_green"]),
        "ci_wall_median_minutes": median(ci_walls),
        "ci_wall_p90_minutes": nearest_rank_p90(ci_walls),
        "pr_wall_median_minutes": median(pr_walls),
        "pr_wall_p90_minutes": nearest_rank_p90(pr_walls),
        "green_pr_wall_median_minutes": median(green_walls),
        "green_pr_wall_p90_minutes": nearest_rank_p90(green_walls),
        "total_runner_median_minutes": median(runner_mins),
        "total_runner_p90_minutes": nearest_rank_p90(runner_mins),
        "summed_wait_median_minutes": median(waits),
        "first_failure_median_minutes": median(failures),
        "wasted_runner_minutes_total": round(sum(p["wasted_runner_minutes"] for p in pr_summaries), 3),
        "runs": pr_summaries,
    }


def _load_jobs(path: Path) -> list[dict[str, Any]]:
    pages = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(pages, dict):
        pages = [pages]
    return [job for page in pages for job in page["jobs"]]


def _load_pr_dir(pr_dir: Path) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    pairs: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    for run_path in sorted(pr_dir.glob("*.run.json")):
        stem = run_path.name[: -len(".run.json")]
        jobs_path = pr_dir / f"{stem}.jobs.json"
        if not jobs_path.is_file():
            raise FileNotFoundError(f"missing jobs file for {run_path}: {jobs_path}")
        pairs.append((json.loads(run_path.read_text(encoding="utf-8")), _load_jobs(jobs_path)))
    return pairs


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", nargs="?", type=Path)
    parser.add_argument("jobs", nargs="?", type=Path, help="gh api --paginate --slurp .../jobs JSON")
    parser.add_argument("--pr-dir", type=Path, help="Directory of <id>.run.json + <id>.jobs.json for one PR SHA")
    parser.add_argument("--cohort-dir", type=Path, help="Directory of per-PR subdirectories")
    parser.add_argument("--cohort", help="Cohort label (ordinary, sensitive, docs, draft)")
    parser.add_argument("--workflows-dir", type=Path, default=DEFAULT_WORKFLOWS_DIR)
    args = parser.parse_args()

    workflows_dir = args.workflows_dir if args.workflows_dir and args.workflows_dir.is_dir() else None
    if args.cohort_dir is not None:
        pr_summaries = [
            summarize_pr(_load_pr_dir(child), cohort=args.cohort, workflows_dir=workflows_dir)
            for child in sorted(args.cohort_dir.iterdir())
            if child.is_dir()
        ]
        print(json.dumps(summarize_cohort(pr_summaries, cohort=args.cohort), indent=2))
        return 0
    if args.pr_dir is not None:
        print(json.dumps(summarize_pr(_load_pr_dir(args.pr_dir), cohort=args.cohort, workflows_dir=workflows_dir), indent=2))
        return 0
    if args.run is None or args.jobs is None:
        parser.error("provide either (run, jobs), --pr-dir, or --cohort-dir")
    print(json.dumps(summarize(json.loads(args.run.read_text(encoding="utf-8")), _load_jobs(args.jobs), workflows_dir=workflows_dir), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
