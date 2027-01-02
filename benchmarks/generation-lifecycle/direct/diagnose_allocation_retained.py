"""Bounded allocation interruption and quarantine observation."""

import json
import uuid
from pathlib import Path

import scheduled_wide as w

e, s = w.e, w.s


def files(c):
    return c.execute(r"""SELECT name,(pg_stat_file(dir||'/'||name,true)).size
        FROM (SELECT 'base/'||oid AS dir FROM pg_database WHERE datname=current_database()) db,
        LATERAL pg_ls_dir(dir) name WHERE name ~ '^[0-9]+(_(fsm|vm|init))?(\.[0-9]+)?$' ORDER BY 1""").fetchall()


def main():
    from recovery_probe import inventory

    from resources import measured, restart

    run = uuid.uuid4().hex
    volume = "pgtrickle-1739-quarantine-" + run
    e.log(volume=volume)
    with (
        Path(f"repair/allocation-{run}.jsonl").open("x") as out,
        measured("quarantine", volume=volume, restarts=True) as (box, c, _),
    ):

        def log(**item):
            out.write(json.dumps(item, default=str) + "\n")
            out.flush()

        try:
            w.setup(c, 200)
            w.quiet(c)
            assert not inventory(c, "allocation_preflight")
            s.enqueue(c, "ga", 1)
            initial = {
                "root": e.one(c, "SELECT g FROM ga.root"),
                "frontier": s.g.state(c, "ga", "engine"),
                "source_counts": c.execute(
                    "SELECT (SELECT count(*) FROM stable_source_a),(SELECT count(*) FROM stable_source_b)"
                ).fetchone(),
                "receipt": s.receipt(c, "ga", 1),
                "files": files(c),
            }
            assert initial["root"] == 0 and initial["receipt"] == (None, None, None)
            log(stage="before_allocation", **initial)
            c.execute("SELECT pg_advisory_lock(7701,109)")
            s.set_paused(c, False, "ga.engine")
            s.enable(c, True)

            def gated():
                failed = c.execute(
                    "SELECT build_id,state,error_detail FROM pgtrickle.pgt_shadow_builds WHERE state IN ('FAILED','ABORTED') ORDER BY build_id"
                ).fetchall()
                if failed:
                    log(stage="first_full_failure", builds=failed)
                    raise AssertionError("build failed before allocation barrier")
                return e.one(
                    c,
                    "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND classid=7701 AND objid=109 AND NOT granted)",
                )

            e.wait(gated)
            waiting = c.execute(
                "SELECT pid,pg_blocking_pids(pid) FROM pg_locks WHERE locktype='advisory' AND classid=7701 AND objid=109 AND NOT granted"
            ).fetchall()
            builds = c.execute(
                "SELECT build_id,generation,state FROM pgtrickle.pgt_shadow_builds ORDER BY build_id"
            ).fetchall()
            intent = c.execute(
                "SELECT request,anchor,root,charge,build FROM ga.intent"
            ).fetchall()
            assert (
                len(intent) == 1
                and intent[0][0] == 1
                and intent[0][2:4] == (0, 768 * 1024**2)
            )
            log(stage="durable_intent", intent=intent, volume=volume)
            uncommitted = inventory(c, "allocation_uncommitted")
            log(
                stage="allocation_uncommitted",
                waiting=waiting,
                builds=builds,
                unaccounted=uncommitted,
                files=files(c),
                db_bytes=e.size(c),
                wal_bytes=e.wal(c),
                root=e.one(c, "SELECT g FROM ga.root"),
                receipt=s.receipt(c, "ga", 1),
            )
            assert e.one(c, "SELECT g FROM ga.root") == initial["root"]
            assert s.receipt(c, "ga", 1) == initial["receipt"]
            # Make restart inspection stable before allowing another scheduled job.
            c = restart(box, c)
            assert e.one(c, "SHOW pg_trickle.enabled") == "off"
            unknown = inventory(c, "allocation_after_restart")
            assert e.one(c, "SELECT g FROM ga.root") == initial["root"]
            assert s.g.state(c, "ga", "engine") == initial["frontier"]
            assert s.receipt(c, "ga", 1) == initial["receipt"]
            log(
                stage="after_restart",
                unaccounted=unknown,
                db_bytes=e.size(c),
                wal_dir=e.one(c, "SELECT sum(size)::bigint FROM pg_ls_waldir()"),
                files=files(c),
                root=e.one(c, "SELECT g FROM ga.root"),
                frontier=s.g.state(c, "ga", "engine"),
                receipt=s.receipt(c, "ga", 1),
                slots=c.execute(
                    "SELECT g,charge,leaf,marker,build_id FROM ga.slots ORDER BY g"
                ).fetchall(),
                builds=c.execute(
                    "SELECT build_id,generation,state,error_detail FROM pgtrickle.pgt_shadow_builds ORDER BY build_id"
                ).fetchall(),
            )
            assert unknown, "inconclusive interruption, leave scheduling off"
            assert unknown == uncommitted and not builds
            assert e.size(c) + 768 * 1024**2 < 3 * 1024**3
            assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 0
            before = e.one(c, "SELECT count(*) FROM pgtrickle.pgt_shadow_builds")
            watermark = e.one(
                c,
                "SELECT coalesce(max(job_id),0) FROM pgtrickle.pgt_scheduler_jobs",
            )
            before_slots = c.execute(
                "SELECT g,charge,leaf,marker,build_id FROM ga.slots ORDER BY g"
            ).fetchall()
            try:
                s.enable(c, True)
                e.wait(
                    lambda: e.one(
                        c,
                        f"SELECT count(*)>=2 FROM pgtrickle.pgt_scheduler_jobs WHERE job_id>{watermark} AND outcome_detail LIKE '%file reconciliation%'",
                    )
                )
                after = e.one(c, "SELECT count(*) FROM pgtrickle.pgt_shadow_builds")
                assert before == after, (before, after)
                assert e.one(c, "SELECT g FROM ga.root") == initial["root"]
                assert (
                    c.execute(
                        "SELECT g,charge,leaf,marker,build_id FROM ga.slots ORDER BY g"
                    ).fetchall()
                    == before_slots
                )
                assert inventory(c, "allocation_after_refusal") == unknown
                assert (
                    c.execute(
                        "SELECT request,anchor,root,charge,build FROM ga.intent"
                    ).fetchall()
                    == intent
                )
                log(
                    stage="quarantine_refused",
                    before=before,
                    after=after,
                    files=files(c),
                    unaccounted=unknown,
                    jobs=c.execute(
                        "SELECT job_id,status,outcome_detail FROM pgtrickle.pgt_scheduler_jobs WHERE job_id>%s AND outcome_detail LIKE '%%file reconciliation%%' ORDER BY job_id",
                        (watermark,),
                    ).fetchall(),
                )
            finally:
                s.enable(c, False)
        finally:
            e.log(volume=volume, manifest=out.name)
            c.close()


if __name__ == "__main__":
    main()
