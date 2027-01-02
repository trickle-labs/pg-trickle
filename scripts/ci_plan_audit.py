"""Compare a proposed selection with actual failures, without modifying the verdict."""

import json
import os
from pathlib import Path

from ci_merge_plan import ROOT, selected_targets


def audit(plan, summary):
    full = json.loads((ROOT / ".github/ci-suites.json").read_text())["pr_full"]
    selected = set(selected_targets(full, plan))
    failed = {case["id"] for case in summary["failed_cases"] + summary["retried_cases"]}
    missed = sorted(case for case in failed if case.split("::", 1)[0] not in selected)
    return {"plan": plan, "selected": sorted(selected), "missed": missed,
            "complete": summary["verdict"] == "passed"}


if __name__ == "__main__":
    directory = Path(os.environ["PGT_TEST_REPORT_DIR"])
    result = audit(os.environ["PROPOSED"], json.loads((directory / "summary.json").read_text()))
    (directory / "selection-audit.json").write_text(json.dumps(result, indent=2) + "\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
        print(f"Proposed **{result['plan']}**. Complete passing shard: {result['complete']}. "
              f"Failed or retried cases outside proposal: {len(result['missed'])}.", file=out)
    if result["missed"]:
        print("::warning::Proposed plan missed failures. Inspect selection-audit.json before rollout.")
