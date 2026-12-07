## Summary

<!-- One or two sentences describing what this PR does. -->

Fixes # <!-- issue number, if applicable -->

## Changes

<!-- Bullet list of what changed and why. -->

-

## Testing

<!-- Record exact commands, observed pass/fail/skipped/unexecuted counts, examined head/base SHA, and any checks not run or inconclusive. Do not mark unrun checks as passed. -->

- [ ] `just fmt && just lint` passes with zero warnings
- [ ] `python3 -m unittest discover -s scripts -p 'test_*.py'` passes (if scripts, CI, or agent metadata changed)
- [ ] `just test-unit` passes
- [ ] `just test-dvm` / `just test-integration` passes (if DVM or DB-facing code changed)
- [ ] `just test-light-e2e` or targeted `scripts/run_e2e_tests.sh --test <target> --retries 0 --no-fail-fast` / `just test-e2e` passes (if SQL API, scheduler, refresh, or CDC changed)
- [ ] `python3 scripts/ci_pr_suite.py --list` passes (if a new `tests/e2e_*.rs` target was added)
- [ ] New tests added for the changed behaviour

## Code review checklist

- [ ] No `unwrap()` / `panic!()` in non-test code
- [ ] All `unsafe` blocks have `// SAFETY:` comments
- [ ] New SQL functions use `#[pg_extern(schema = "pgtrickle")]`
- [ ] `just fmt && just lint` passes with zero warnings
- [ ] Error messages include context (table name, query fragment, etc.)
- [ ] CHANGELOG.md updated under `## [Unreleased]` if user-visible

## Notes for reviewer

<!-- Anything the reviewer should pay particular attention to: preserved defaults/invariants, unexecuted checks or environment limits, independent review focus, or follow-up work. -->
