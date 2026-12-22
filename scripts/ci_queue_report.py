"""Read-only queue and nightly diagnostics. Never used as a qualification verdict."""

import json
import os
import subprocess
from pathlib import Path

from ci_run_metrics import DEFAULT_WORKFLOWS_DIR, summarize


def api(path):
    return json.loads(subprocess.check_output(
        ["gh", "api", "repos/{owner}/{repo}/actions/" + path], timeout=30))


def completed(workflow, event, limit):
    runs = api(f"workflows/{workflow}/runs?event={event}&status=completed&per_page={limit}")["workflow_runs"]
    for run in runs:
        jobs = []
        for page in range(1, 11):
            data = api(f"runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100&page={page}")
            jobs.extend(data["jobs"])
            if len(jobs) >= data["total_count"]:
                break
        if len(jobs) != data["total_count"]:
            raise ValueError("incomplete job listing")
        yield summarize(run, jobs, workflows_dir=DEFAULT_WORKFLOWS_DIR)


def render(results):
    lines = ["## Queue and scheduled checks (latest attempts)",
             "Durations in minutes. Wait is creation-to-start on the critical path. "
             "Each workflow has its own clock. Runner time sums active jobs.",
             "", "| Candidate | Event | Workflow | Result | Elapsed | Runner | Wait | Longest path |",
             "|---|---|---|---|---:|---:|---:|---|"]
    for result in sorted(results, key=lambda r: r["created_at"], reverse=True):
        path = " → ".join(item["name"] for item in result["critical_path"])
        lines.append(f"| `{result['sha'][:10]}` | {result['event']} | [{result['name']}]({result['url']}) "
                     f"| {result['conclusion']} | {result['wall_minutes']:.1f} | {result['execution_minutes']:.1f} "
                     f"| {result['critical_path_breakdown']['runner_wait_minutes']:.1f} | {path} |")
    lines.extend(["", "### Failed or cancelled jobs"])
    for result in results:
        for name in result["failed_jobs"] + result["cancelled_jobs"]:
            lines.append(f"- [{name}]({result['url']}) ({result['event']}, attempt {result['attempt']})")
    return "\n".join(lines)


def main():
    results = [result for workflow in ("ci.yml", "pgvector-conformance.yml")
               for event, limit in (("merge_group", 10), ("schedule", 3))
               for result in completed(workflow, event, limit)]
    Path("queue-report.json").write_text(json.dumps(results, indent=2) + "\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
        print(render(results), file=output)


if __name__ == "__main__":
    main()
