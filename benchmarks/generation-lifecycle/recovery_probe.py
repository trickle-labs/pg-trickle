"""Attribute relation files after crashing the installed publication transaction."""

import re
import sys

import experiment as e


def manifest(c):
    return {
        path: (oid, name)
        for path, oid, name in c.execute(
            """SELECT pg_relation_filepath(oid), oid, relname FROM pg_class
            WHERE relkind IN ('r','m','i','t','S') AND pg_relation_filepath(oid) IS NOT NULL"""
        )
    }


def inventory(c, label, attempted=None):
    # The fixture uses the database's default tablespace. Include forks and segments.
    files = c.execute(
        r"""SELECT dir||'/'||name,(pg_stat_file(dir||'/'||name,true)).size
        FROM (SELECT 'base/'||oid AS dir FROM pg_database WHERE datname=current_database()) db,
        LATERAL pg_ls_dir(dir) name
        WHERE name ~ '^[0-9]+(_(fsm|vm|init))?(\.[0-9]+)?$' ORDER BY 1"""
    ).fetchall()
    owners = manifest(c)
    owned = 0
    unknown = []
    zeros = 0
    for path, size in files:
        assert size is not None, path
        base = re.split(r"[_.]", path, maxsplit=1)[0]
        if base in owners:
            owned += size
        elif size:
            unknown.append((path, size, (attempted or {}).get(base)))
        else:
            zeros += 1
    assert sum(size for _, size in files) == owned + sum(row[1] for row in unknown)
    e.log(
        inventory=label,
        owned_bytes=owned,
        unaccounted=unknown,
        zero_unmapped_count=zeros,
        db_bytes=e.size(c),
        wal_dir=e.one(c, "SELECT sum(size)::bigint FROM pg_ls_waldir()"),
    )
    return unknown


def checkpoint(c):
    c.execute("CHECKPOINT")
    c.execute("CHECKPOINT")


def pointer_only(c):
    c.execute("ALTER TABLE generations ATTACH PARTITION l1 FOR VALUES IN (1)")
    assert c.execute("UPDATE root SET g=1 WHERE g=0").rowcount == 1
    assert c.execute("DELETE FROM w0").rowcount == 1
    c.execute("UPDATE slots SET charge=0 WHERE g=1")


def probe(full):
    with e.box_for_run() as box:
        c = e.connect(box)
        e.setup(c)
        e.initial(c)
        if full:
            e.mutate(c, 0)
        before = e.snapshot(c)
        for cycle in range(2):
            checkpoint(c)
            assert not inventory(c, "before")
            assert e.reserve(c, 1) == "ok"
            e.indexes(c, 1)
            if not full:
                # Finish physical construction before entering the publication transaction.
                c.execute("INSERT INTO l1 SELECT 1,e.* FROM engine e")
            old = manifest(c)
            attempted = {}

            def publish(worker, attempted=attempted, old=old, cycle=cycle):
                start = e.now()
                phases = e.publish(worker) if full else {}
                if not full:
                    pointer_only(worker)
                    phases["pointer_and_attach_ms"] = e.ms(start)
                attempted.update(
                    {
                        path: owner
                        for path, owner in manifest(worker).items()
                        if path not in old
                    }
                )
                e.log(full=full, cycle=cycle, new_filenodes=attempted, **phases)

            c = e.interrupt(box, c, publish, True)
            assert before == e.snapshot(c)
            assert e.identity(c, 1, True)
            assert e.one(c, "SELECT count(*) FROM w0") == 1
            assert e.one(c, "SELECT count(*) FROM l1") == (0 if full else e.N)
            assert old == manifest(c)
            e.equal(c, f"SELECT {e.fields} FROM engine", "SELECT * FROM live")
            inventory(c, "restart", attempted)
            checkpoint(c)
            durable = inventory(c, "checkpointed", attempted)
            with c.transaction():
                e.drop(c, 1, True)
            checkpoint(c)
            residual = inventory(c, "dropped_and_checkpointed", attempted)
            if residual:
                assert full and residual == durable
                assert all(row[2] is not None for row in residual), residual
                c.execute("VACUUM engine")
                checkpoint(c)
                assert inventory(c, "vacuumed", attempted) == residual
                e.log(
                    admission="refused", detected_bytes=sum(row[1] for row in residual)
                )
                if e.unmapped(c):
                    assert e.reserve(c, 1) == "quarantine"
                break
            assert not inventory(c, "readmission")
            if not full:
                e.check_parent(c)
                for child in ("gold_a", "gold_b"):
                    e.check_child(c, child)
        else:
            # Demonstrate actual readmission in the same database after both faults.
            assert not inventory(c, "verified_retry")
            assert e.reserve(c, 1) == "ok"
        c.close()


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (["small"], ["wide"]):
        raise RuntimeError("use small or wide with assertions enabled")
    probe(False)
    probe(True)
    e.log(passed=True)
