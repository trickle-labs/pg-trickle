# Compare two binary COPY exports offline

Use `binary-multiset` to count exactly which side has more occurrences of
each distinct row, summed over all rows. Order can differ. For example, two
copies of A and one B on the left versus one A and two B on the right give
one missing A and one extra B. The tool reports counts only.

An operator can compare an independently exported reference query with a
differential result at the same logical cut, or compare exports before and
after an upgrade, package change or server change. Supply immutable files,
a consistent snapshot policy and an agreed serialization contract. This
optional tool never connects to a database, verifies snapshot consistency
or runs as part of the extension.

## Build and try it

From a checkout on 64-bit Linux or macOS, use a C11 compiler, Make,
`shasum`, `pkg-config` and OpenSSL development files providing `libcrypto`
(e.g. libssl-dev on Ubuntu). Python 3.9+ is for examples and tests.
Run in a fresh directory for the example files.

```sh
work=$(mktemp -d)
make -C scripts/binary-multiset OUT="$work/binary-multiset"
cd "$work"
mkdir -m 700 scratch
python3 - <<'PY'
import struct
from pathlib import Path

def copy(values):
    data = b"PGCOPY\n\xff\r\n\0" + bytes(8)
    for value in values:
        data += struct.pack(">hi", 1, len(value)) + value
    return data + b"\xff\xff"

Path("left.copy").write_bytes(copy([b"a", b"b", b"a"]))
Path("right.copy").write_bytes(copy([b"b", b"a", b"a"]))
PY
./binary-multiset --scratch scratch --fields 1 --arena 14 --record 7 left.copy right.copy > result.json
python3 -m json.tool result.json
```

The comparison exits 0 with three rows, 42 input bytes and two runs per
side, 66 scratch bytes and no differences. Remove one `b"a"` from the
right fixture to get exit 1, `missing=1` and `extra=0`.

## CLI and supported data

```text
binary-multiset --scratch DIR --fields N [--arena A] [--record R] [--runs K]
                [--file F] [--scratch-bytes S] LEFT RIGHT
binary-multiset --help
binary-multiset --version
```

Each option occurs at most once, before the two regular file paths.
Use positive unsigned decimal values. Set `N` to the expected number of
fields (1–32767) on **both** sides, even for an empty result.
The only input format is PostgreSQL binary COPY with these restrictions.

* The exact 11-byte signature is `PGCOPY\n\xff\r\n\0`. Both following
  32-bit words (flags and extension length) must be zero. No OIDs,
  extensions, compression or protocol message wrappers are accepted.
* Framing integers use big-endian order. Each row starts with a signed
  16-bit count equal to N. Each field has a signed 32-bit length followed
  by exactly that many bytes. −1 means NULL with no payload. Zero means
  an empty payload. Other negatives are invalid. Embedded zero bytes and
  arbitrary binary payloads are allowed.
* A signed 16-bit −1 in place of a row count ends the file. EOF must follow
  immediately. Header plus trailer (21 bytes) is a valid empty result.
  Empty files, truncation, wrong counts and trailing data fail.
* A record is the whole wire tuple including count, length words and
  payloads. Comparison uses all bytes and the length, including repeated
  rows. It never treats matching digests as equality.

**Binary equality has no general SQL equivalence guarantee.** Establish
matching column order, types, schemas, type send functions, encoding,
collation assumptions, numeric representation and version compatibility
beforehand. For example, equal numeric values with different scales can
have different bytes. COPY carries no schema here. The tool cannot validate
type-specific payloads or detect a validly framed but unintended export.

## Results and failures

Capture stdout separately from stderr. Accept evidence only after the
process exits normally with **both** a complete JSON object and the
matching status. A comparison emits exactly one object, with no final
newline. Never reuse stale output or accept partial files. If archiving,
write to a fresh temporary file and publish only after validating the result
and exit code. Retain both input digests, stdout digest, exit status,
diagnostics, source revision and build environment.

| Exit | Disposition |
| --- | --- |
| 0 | `equal`, both discrepancy counts zero |
| 1 | `unequal`, complete comparison with at least one discrepancy |
| 2 | `invalid`, including malformed framing, oversized tuple or bad configuration |
| 3 | `failure`, including I/O, allocation, digest, file, run or scratch budget failure |
| Signal | Interrupted, no verdict. Normal POSIX signal status applies, e.g. shell 130 for INT or 143 for TERM |

Schema 1 uses JSON integers for all counts and limits. `--version` prints
the three identity fields. Comparison results include the following fields.

| Field | Meaning |
| --- | --- |
| `schema`, `tool`, `source_sha256` | 1, `binary-multiset/1.0`, lowercase SHA-256 of verify.c at build time |
| `outcome` | Disposition above |
| `left`, `right` | Each contains `sha256` of the original file in input order, `rows` counting occurrences, `bytes` including header and trailer, and `runs` |
| `missing`, `extra` | Left occurrences absent on the right, and right occurrences absent on the left, respectively, after pairing identical tuples one for one |
| `fields`, `scratch_bytes` | Configured N and total logical spill bytes |
| `limits` | Effective `arena`, `record`, `runs`, `file`, `scratch_bytes` |

For exits 2 and 3 the error object carries the identity, `outcome`,
`phase` (configuration, left, right or merge) and `error` instead of
comparison data. Signals and stdout failures may leave no usable JSON.
Operational diagnostics go to stderr. Checks stop at the first failure.

## Bounds and storage

Defaults are also hard maxima. Lower them for a smaller budget.

| Option | Default | Enforcement |
| --- | ---: | --- |
| `--arena` | 67108864 | Bytes of tuple storage in one sorted batch |
| `--record` | 1048576 | Tuple bytes, at least 2 + 4N and at most the arena |
| `--runs` | 64 | Maximum runs per side, no further merge passes |
| `--file` | 3221225472 | Each input and, separately, the sum of its run files in bytes |
| `--scratch-bytes` | 6442450944 | Both sides' total logical run bytes |

One side at a time fills the arena and sorts references with `qsort`.
Generation needs A + R bytes plus at most 262144 record references
(16 bytes each on typical 64-bit builds). Each spill holds one four-byte
native length and the tuple per occurrence. Reserve the sum of tuple bytes
plus four times the total row count, filesystem overhead and headroom.
An input within F can still exceed run or scratch limits. Quotas, free
space and physical blocks are external concerns.

The merge scans up to 2K heads per step and holds at most 2KR bytes of
head payload (128 MiB at defaults). At most 2K run descriptors, one input
and one directory are held in addition to standard and library descriptors.
Allow extra memory for stdio, hashes, metadata, allocator, sort workspace
and OS cache. These are algorithmic bounds, not a process RSS limit.
Byte budgets are checked by subtraction before adding. Even the smallest
tuple costs ten spill bytes, bounding all 64-bit occurrence counters.
After sync, on fully consumed 1 MiB windows and on the final tail the tool
requests cache discard where `POSIX_FADV_DONTNEED` exists. Advice can fail
or be ignored. No eviction, memory availability or speed is guaranteed.

## Ownership and interruption

Use a trusted local filesystem, trusted path ancestors and an existing
directory owned by the effective user with mode 0700. Omit a trailing
slash. Final symlinks are refused. Keep untrusted users, ACL grants and
concurrent file modifiers out of this private workspace. Do not run
privileged. No protection against a malicious process with the same UID
or concurrent in-place input edits is assumed. Independent tool instances
may share a root but each has its own budgets.

Each spill exclusively creates a 0600 file relative to the opened root,
checks the directory entry against its descriptor and unlinks it before
writing any data. Catchable termination is deferred through that short
section. Runs stay open until consumed. Sync, digest, byte counts and
EOF checks protect the merge. On errors or signals the kernel closes
outstanding descriptors. No recursive deletion or automatic recovery occurs.
A crash, SIGKILL or unlink failure during creation could leave an empty
`.binary-multiset-PID-HEX` entry. After confirming the process is gone,
ownership, file type, identity and zero length, remove only that specific
entry. Investigate anything ambiguous. Unlinking provides no secure erasure.

## Tests and provenance

From the repository root run the following.

```sh
make -C scripts/binary-multiset test
CFLAGS='-O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer' python3 scripts/test_binary_multiset.py -v
```

CI discovers [the same suite](../test_binary_multiset.py) through the existing
script checks. It compiles the normal executable and a separate `fault-test`
build. Only the latter simulates failures. See [evidence](EVIDENCE.md)
for the extraction source, oracle and limitations. No PostgreSQL, Docker,
database workload or release qualification is required.
