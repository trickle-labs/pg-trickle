"""Bound the disposable fixture and record actual cluster allocations."""

import os
import shutil
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Event

import scheduled_wide as w

e = w.e
restarting = Event()


def restart(box, c):
    restarting.set()
    try:
        return w.s.restart_disabled(box, c)
    finally:
        restarting.clear()


@contextmanager
def measured(label, path="direct", plans=False, volume=None, restarts=False):
    directory = Path("repair") / f"{label}-{time.time_ns()}"
    directory.mkdir()
    e.log(directory=directory)
    container = w.container(path, plans)
    if volume:
        container = container.with_volume_mapping(volume, "/var/lib/postgresql", "rw")
    with container as box, ThreadPoolExecutor(1) as pool:
        raw = box.get_wrapped_container()
        stop = Event()

        def sample():
            try:
                with (directory / "disk.tsv").open("x") as f:
                    while not stop.is_set():
                        try:
                            result = raw.exec_run(
                                [
                                    "sh",
                                    "-c",
                                    """df -k "$PGDATA" | tail -1 | awk '{print $4}'
du -sk "$PGDATA" 2>/dev/null | cut -f1
du -sk "$PGDATA/pg_wal" | cut -f1
cat /sys/fs/cgroup/memory.peak
du -sk "$PGDATA/base/pgsql_tmp" 2>/dev/null | cut -f1""",
                                ]
                            )
                            values = list(map(int, result.output.split()))
                            if len(values) < 4:
                                raise RuntimeError(result.output)
                        except Exception:
                            if not restarts or not restarting.is_set():
                                raise
                            print(time.time_ns(), "restart", file=f, flush=True)
                            stop.wait(0.5)
                            continue
                        free = shutil.disk_usage(".").free
                        print(
                            time.time_ns(), free, *values, file=f, sep="\t", flush=True
                        )
                        assert (
                            min(free, values[0] * 1024) > 7.5 * 1024**3
                            and values[1] < 7.5 * 1024**2
                        )
                        stop.wait(1)
            except Exception:
                if not stop.is_set():
                    os.kill(os.getpid(), signal.SIGALRM)
                    raise

        c = e.connect(box)
        e.log(
            image=raw.image.id,
            pg=e.one(c, "SHOW server_version"),
            workers=e.one(c, "SHOW pg_trickle.max_parallel_workers"),
            locked=e.one(c, "SHOW pg_trickle.full_refresh_strategy"),
        )
        assert e.one(c, "SHOW pg_trickle.full_refresh_strategy") == "locked"
        assert e.one(c, "SHOW pg_trickle.max_parallel_workers") == "2"
        assert e.one(c, "SHOW bench.path") == path
        future = pool.submit(sample)
        try:
            yield box, c, directory
        finally:
            stop.set()
            (directory / "server.log").write_bytes(raw.logs())
            c.close()
            future.result()
