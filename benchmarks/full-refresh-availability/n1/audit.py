"""Offline N1 admission checks. Inputs are sealed evidence, never driver code."""

import json
import math
import struct
import sys
from pathlib import Path

from sessions import SETTINGS, SERVER, OPTIONS, verify


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def check_trace(data):
    samples = list(struct.iter_unpack("<18Q", data))
    require(len(samples) >= 2, "short trace")
    gaps = []
    for i, sample in enumerate(samples):
        h = 14695981039346656037
        for b in struct.pack("<17Q", *sample[:-1]):
            h = ((h ^ b) * 1099511628211) % 2**64
        require(sample[-1] == h and sample[0] == i, "checksum or sequence")
        require(0 <= sample[2] - sample[1] <= 100_000_000, "read stalled")
        require(0 < sample[3] <= sample[4] < 5632 * 2**20 and not sample[5]
                and not any(sample[10:13]) and sample[16] > 32 * 2**30, "resource limit")
        if i:
            prev = samples[i - 1]
            require(all(sample[k] >= prev[k] for k in (4, 13, 14, 15)), "counter reset")
            for k in (1, 2):
                gap = sample[k] - prev[k]
                require(0 < gap <= 100_000_000, "monitor gap")
                gaps.append(gap)
    span = samples[-1][2] - samples[0][2]
    require(span >= 5_000_000_000 and max(gaps) < 50_000_000, "stress gate")
    return dict(samples=len(samples), span_ns=span, max_gap_ns=max(gaps),
                peak_bytes=samples[-1][4], max_file_bytes=max(s[6] for s in samples))


def offline(path):
    require("lock_timeout=25ms" in SERVER and OPTIONS == "-c lock_timeout=25ms", "startup")
    for name in ("setup", "helper", "live", "gold", "other", "writer", "reader",
                 "builder", "verifier", "monitor", "cleanup", "ddl"):
        row = (1, None, "postgres", name, "read committed", "utc")
        verify((*row, SETTINGS), name, "read committed")
        for bad in (None, "0", "100ms"):
            config = SETTINGS.copy()
            if bad is None:
                del config["lock_timeout"]
            else:
                config["lock_timeout"] = bad
            try:
                verify((*row, config), name, "read committed")
            except RuntimeError:
                continue
            raise ValueError("bad connection admitted")
    gaps = [float(line.split()[1]) for line in path.read_text().splitlines()]
    require(len(gaps) == 7736 and max(gaps) == 0.186160 and sum(g > .1 for g in gaps) == 1,
            "historical monitor trace mismatch")
    return dict(session_positive=12, session_negative=36, rejected_gap_ms=1000*max(gaps))


def forecast(path):
    # Apply the earlier installed COPY comparison model, not file-only generation speed.
    a, b = json.loads(path.read_text())["arms"][:2]
    result = {}
    for key in ("snapshot", "silver", "gold"):
        checks = [arm["merge"][key] for arm in (a, b)]
        width = max(c["values"][4] / c["values"][0] for c in checks)
        rate = min(sum(c["values"][4:6]) / c["seconds"] for c in checks)
        result[key] = dict(bytes_per_row=width, bytes_per_second=rate,
                           seconds_per_pair=2 * width / rate)
    for arm in (a, b):
        c = arm["construction"]
        initial = c["counts"][0]
        n = c["n"]
        # Seed octiles. All warmup inserts land in the open last range.
        # Eight snapshots, one inter-wave and one final cut, then five cycles.
        # Favorable sensitivity: no further growth or cost for the residual itself.
        candidate = sum(i*n//8 for i in range(1, 8)) + 3*initial
        live = 10*initial
        after = 5*initial
        gold = 6*arm["merge"]["gold"]["values"][0]
        seconds = (candidate * result["snapshot"]["seconds_per_pair"]
                   + (live + after) * result["silver"]["seconds_per_pair"]
                   + gold * result["gold"]["seconds_per_pair"])
        total = c["begin"] + c["elapsed"] + seconds + 35
        limit = 150 if n == 20000 else 300
        require(math.isfinite(total) and total > 0, "invalid forecast")
        result[str(n)] = dict(candidate=candidate, live=live, after=after, gold=gold,
                              setup_s=c["begin"], construction_s=c["elapsed"],
                              verification_s=seconds, total_s=total, limit_s=limit,
                              within_time=total <= limit)
    return result


if __name__ == "__main__":
    command, filename = sys.argv[1:]
    path = Path(filename)
    if command == "stress":
        verdict = check_trace(path.read_bytes())
    elif command == "offline":
        verdict = offline(path)
    elif command == "forecast":
        verdict = forecast(path)
    else:
        raise ValueError(command)
    print(json.dumps(verdict, indent=2, allow_nan=False))
    if command == "forecast" and not all(verdict[k]["within_time"] for k in ("20000", "200000")):
        sys.exit(2)
