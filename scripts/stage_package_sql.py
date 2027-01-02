#!/usr/bin/env python3
"""Verify raw pgrx exports and migrations before staging the reviewed install SQL."""

import argparse
import shutil
from pathlib import Path

import check_sql_api_policy as api
from check_upgrade_boundary import EDGE, version


def stage(package: Path, *, check_only: bool = False) -> None:
    controls = list(package.rglob("pg_trickle.control"))
    if len(controls) != 1:
        raise ValueError(f"expected one pg_trickle.control under {package}")
    control = controls[0]
    current = api.cargo_version()
    if f"default_version = '{current}'" not in control.read_text().splitlines():
        raise ValueError(f"package control does not match Cargo version {current}")
    sql = api.REPO_ROOT / "sql"
    archive = sql / "archive" / f"pg_trickle--{current}.sql"
    generated = control.with_name(archive.name)
    if generated.is_symlink():
        raise ValueError(f"install script must be a regular file: {generated}")
    migrations = {p.name: p for p in sql.glob("pg_trickle--*--*.sql")}
    expected = set(migrations) | {archive.name}
    actual = {p.name for p in control.parent.glob("pg_trickle--*.sql")}
    if expected != actual:
        raise ValueError(f"unexpected or missing package SQL: {sorted(actual ^ expected)}")
    for name, path in migrations.items():
        edge = EDGE.fullmatch(name)
        if not edge or version(edge[2]) > version(current):
            raise ValueError(f"invalid or future migration in active SQL: {name}")
        if control.with_name(name).read_bytes() != path.read_bytes():
            raise ValueError(f"packaged migration differs from {path}")

    policy = api.load_policy(api.DEFAULT_POLICY_PATH)
    for path in (generated, archive):
        if api.emit_validation_report(api.validate_policy(api.load_packaged_sql(path), policy)):
            raise ValueError(f"SQL API drift in {path}")
    if not check_only:
        shutil.copyfile(archive, generated)
    print(f"Checked {len(policy)} SQL signatures and {len(migrations)} migrations for {current}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    stage(args.package, check_only=args.check_only)
