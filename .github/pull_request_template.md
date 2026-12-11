## Summary

<!-- One or two sentences describing what this PR does. -->

Fixes # <!-- issue number, if applicable -->

## Changes

<!-- Bullet list of what changed and why. -->

-

## Testing

<!-- Record exact commands, observed counts/outcomes, examined head/base SHAs, working-tree changes if any, and installed package/image identity where relevant. Distinguish passed, failed, skipped, pending, not run, and not applicable (with reasons). Do not mark unrun checks as passed. -->
<!-- Select every applicable layer using AGENTS.md and docs/CI_COVERAGE.md. Passing a lower layer does not replace required installed-extension or full-harness qualification. Retain all required hosted checks. -->

- [ ] `just fmt && just lint` passes with zero warnings
- [ ] `python3 -m unittest discover -s scripts -p 'test_*.py'` passes
- [ ] `just test-unit` passes (runtime/harness changes; explain non-runtime omissions)
- [ ] `just test-dvm` passes (DVM component changes)
- [ ] `just test-integration` passes (DB-facing integration changes)
- [ ] `just test-light-e2e` passes (applicable installed-extension light coverage)
- [ ] Required full-harness E2E passes (targeted `scripts/run_e2e_tests.sh --test <target> --retries 0 --no-fail-fast` with verified/built candidate image, or `just test-e2e` as appropriate)
- [ ] `python3 scripts/ci_pr_suite.py --list` passes (if a new `tests/e2e_*.rs` target was added)
- [ ] New tests added for the changed behaviour (where applicable)

## Code review checklist

- [ ] No `unwrap()` / `panic!()` in non-test code
- [ ] All `unsafe` blocks have `// SAFETY:` comments
- [ ] New SQL functions use `#[pg_extern(schema = "pgtrickle")]`
- [ ] `just fmt && just lint` passes with zero warnings
- [ ] Error messages include context (table name, query fragment, etc.)
- [ ] CHANGELOG.md updated under `## [Unreleased]` if user-visible

## Notes for reviewer

<!-- Anything the reviewer should pay particular attention to: preserved defaults/invariants, unexecuted checks or environment limits, independent review focus, or follow-up work. -->
