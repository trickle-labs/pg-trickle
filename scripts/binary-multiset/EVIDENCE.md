# Offline extraction record for #1857

## Source verification before extraction

Base `8c70a90e34662fc476b94b0d4564323e4eea72d2`. The research files live at
[34d5d571](https://github.com/trickle-labs/pg-trickle/tree/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results).
I read the pinned Git blobs into fresh temporary directories. The first
archive pipe produced no files, so I used individual `git show REV:path` reads.
Both outer manifests passed (4 entries each). SHA-256 identities follow.

| File | 1852-file-merge-20261226 | 1852-probe-20261226 |
| --- | --- | --- |
| MANIFEST.sha256 | 5182cb3d7da240cac90ef30a5898eaf7df0704df2b41d91f45f3ea3c3a3f7820 | f7cb155134c30a13eaacea6e606fe734556454d0f13330621e6e80eb462c1c67 |
| raw.tar.gz | 73826c0f01b570d3017e8519ffe8bc0a46737e140bf938b181dab43f6a1c2621 | 0cd54dfd14e30f9622275651ba0a634745ff023de04622fe3481364e43c58d8e |
| analysis.json | 3ec77a59540e777f27f5df0fc5b94ab72a3eb8a3c2f25353d9cdeab3ae5ce0cb | f608b64703ec2207c4649832a4ff0a3a5459a0b7122435d9ae52e8b7036e0f9d |

For each pinned results directory run the following in a fresh copy.
Use `reduce.py` for the probe, which has no inner archive manifest.

```sh
shasum -a 256 -c MANIFEST.sha256
work=$(mktemp -d)
tar -xzf raw.tar.gz -C "$work"
(cd "$work" && shasum -a 256 -c archive.sha256 && python3 analyze.py > computed.json)
cmp "$work/computed.json" analysis.json
```

Both comparisons matched byte for byte. All 52 entries of file-merge
`archive.sha256` (15c16bb48bdadf50390c3636f5660daaab43b196e00a7362b90fa11d1a99e592)
passed. The PIN files matched. All 9 retained probe PIN entries and 18 retained
campaign.sha256 entries verified. The archives intentionally omit native
executables (2 probe and 5 campaign entries). Their historical hashes are
records only. Both copies of Stage A verify.c matched
`b7f3cecfff072d2a4ac1976ededba47730b429cea573154b2dde950e37ccfa77`.

## Implementation plan and boundaries

Extract the normal file-merge raw.tar.gz **window.c**
(`245af7ef56c03b13b915672d3ab633af4d5eeeec2d84c4f2a6efdfde771f5b6e`,
tools/verifier in build.sh). Keep C, capped arena and descriptor vector,
length-aware byte comparison, sorted spills, linear minimum selection,
one head per run, consumed-window and final-tail advice, count and EOF checks.
Use one process with private, immediately unlinked run files under an owned
directory. Fail closed on format, budget, allocation and I/O errors. Let the
kernel release descriptors on signals. Report versioned JSON after comparison.

Read whole binary COPY tuples with explicit arity in place of the historical
single-column envelope containing an OID-tagged fixture. Drop seed, branch,
62-field and ID checks, tiny modes, inter-process manifests, RSS, FILE_TEST
(tools/measure), generator, drivers, scheduling and publication.
Use a small Make build, script unittest discovery in existing CI, a Python
Counter oracle and test-only I/O and signal controls. Document the limits
and reproduction here and in [README](README.md).

Historical only: the file-only comparison covered 3,551,000 occurrences per
side. The probe included small installed checks. No large concurrent
PostgreSQL comparison passed. Neither result qualifies this extraction.
No workload replay, #1519 resumption, release gate or TimescaleDB integration.

## Standalone verification on 2026-12-26

Implementation commit `18f4df99d242d99ede1ad22ec855f958ed4af7ff`.
The tested working files were committed unchanged. Apple Clang 21.0.0
(clang-2100.4.1.1, arm64-apple-darwin27.2.0), libcrypto 4.1.1,
Python 3.15.3. Make used C11, -Wall -Wextra -Werror -pedantic -O2.
The normal executable was built with `make OUT=<temporary-directory>/verify`
in this directory. Local SHA-256 identities follow. Executable bytes
can vary with build environment.

| Object | SHA-256 |
| --- | --- |
| verify.c | 8faa30419d08d9d222d458726715edb86d937ea29179d2a3f492323a9c74931e |
| verify | 63c93afc4608693ff0a0bd4928b26eb873f6d33b56ac38b415693b452fe5f7f5 |
| README left.copy | 13125f254e8bb27975a691783598dbd3bc8066587a7cd98870623c74c8436825 |
| README right.copy | d70cc8d9a449a0d4aa1f76a77a34a9ce5c88a2773c42b1513a8aa7cdf446ef18 |
| README result.json | c8f27d5c87a91c86f6b6336bb9461f2e3a386d75c6d8373fb4a0de7c561a4497 |
| Oracle transcript | 484da7c2f115dbb380a36abdd301cdc6c60687c85f7e54a43e112ba3b73a897a |

The README example returned equality, two runs per side. The transcript
hash covers 140 normal comparisons in test_regressions then test_seeded_oracle
order. For each comparison append the three raw 32-byte SHA-256 digests of
left file, right file and unmodified stdout to one SHA-256 context.

* `make -C scripts/binary-multiset test` passed 9 groups. A separate count
  of process launches confirmed 244 normal and 17 fault invocations.
  Counter over Python tuples agreed on 68 equal and 72 unequal pairs,
  including both directional counts. The 20 fixed comparisons use 32-byte
  records and arena, including 64 runs per side. Seed 1857 generated 40
  pairs, each tested with 32, 73 and 512-byte arenas and a 32-byte cap.
* The README sanitizer command passed all 9 groups. No ASan or UBSan
  diagnostics. Static analysis in this directory also passed with
  `clang --analyze -Xanalyzer -analyzer-output=text -std=c11 -DTOOL_NAME='"binary-multiset/1.0"' -DSOURCE_SHA='"analysis"' $(pkg-config --cflags libcrypto) verify.c`.
* Negative controls rejected malformed inputs, every proper prefix of a
  two-row export, exhausted budgets, failed reads and writes, corrupted
  runs and substituted scratch names. TERM while spilling and INT while
  merging yielded signal termination with empty stdout. Failed and partial
  result writes returned 3 without a parseable verdict. Two synchronized
  comparisons completed in the same root. Unrelated sentinels survived.

## First attempts and disposition

* The first build and analysis could not see O_NOFOLLOW under macOS POSIX
  feature selection. Enabling Darwin declarations retained the check.
  The initial eight test groups passed (the local log wrapper separately
  errored on zsh's read-only status variable). Static review prompted
  name and inode checks, distinct fault identity and a ninth group covering
  output errors. The initial transcript collection wrapper had a shell
  parse error before execution. Direct Python collection succeeded.
* `just fmt && just lint` exited 0 with five unused-parameter diagnostics
  in installed Homebrew PostgreSQL headers. `just fmt` followed by
  `CFLAGS="-isystem $(pg_config --includedir-server)" just lint` passed
  with zero warnings, classifying the external headers as system includes.
* `python3 -m unittest discover -s scripts -p 'test_*.py'` in the sandbox
  ran 652 tests with 5 field-regression failures, 1 process-inspection error
  and 1 skip. The sandbox denied /dev/fd and ps. Host execution with
  `-v` passed 651, skipping only the Linux stat/sha256sum test on macOS.
* `just check-docs-drift`, `python3 scripts/gen_plans_index.py --check`,
  `python3 scripts/ci_pr_suite.py --list` (104 targets) and
  `python3 scripts/check_docs_truth.py --docs-dir "$PWD/scripts/binary-multiset"`
  passed. The global truth check reported six existing references
  (refresh_stream_table_concurrent and pg_trickle.so). `python3 check_links.py`
  exited 0 while listing 45 broken links under unchanged docs.
  `actionlint .github/workflows/ci.yml` reported ten embedded ShellCheck
  findings. The workflow syntax check with `-shellcheck=''` passed.
  Base copies reproduced the truth and workflow findings. Git archive
  excludes docs and scripts, so these checks used tracked files verified
  against the base. No workflow, allowlist or shared documentation fixes
  are included.
* Non-runtime paths only. No Rust runtime tests, server, Docker, installed
  extension or release campaign was used to verify this tool.
