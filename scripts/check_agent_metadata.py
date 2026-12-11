#!/usr/bin/env python3
"""Validate agent instructions, skill contracts, and declarative Codex TOML files."""

from __future__ import annotations

import argparse
import json
import re
import stat
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ALLOWED_AGENT_TOML_KEYS = frozenset(
    {
        "name",
        "description",
        "developer_instructions",
        "model",
        "model_reasoning_effort",
    }
)
ALLOWED_SKILL_FRONTMATTER_KEYS = frozenset(
    {
        "name",
        "description",
        "argument-hint",
        "license",
        "compatibility",
        "metadata",
    }
)
AGENT_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")
SKIP_SCAN_DIRS = frozenset({".git", "target", ".cargo-target", "_e2e_pkg", "node_modules"})


def _ensure_safe_regular_text_file(path: Path, root: Path, errors: list[str]) -> str | None:
    if path.is_symlink():
        try:
            resolved = path.resolve(strict=True)
            resolved.relative_to(root.resolve())
        except (OSError, ValueError):
            errors.append(f"{path.relative_to(root)}: symlink escapes repository or is broken")
            return None
        errors.append(f"{path.relative_to(root)}: symlink not permitted for reviewed agent metadata")
        return None
    if not path.is_file():
        errors.append(f"{path.relative_to(root)}: expected regular file")
        return None
    mode = path.stat().st_mode
    if mode & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH):
        errors.append(f"{path.relative_to(root)}: executable permission bit is not permitted")
    raw = path.read_bytes()
    if b"\x00" in raw:
        errors.append(f"{path.relative_to(root)}: contains NUL byte")
        return None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        errors.append(f"{path.relative_to(root)}: invalid UTF-8 ({exc})")
        return None
    if not text.strip():
        errors.append(f"{path.relative_to(root)}: file is empty")
        return None
    if text.lstrip("\ufeff").startswith("#!"):
        errors.append(f"{path.relative_to(root)}: shebang '#!' is not permitted")
    return text


def _parse_frontmatter(text: str, rel: Path, errors: list[str]) -> tuple[dict[str, str], str] | None:
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        errors.append(f"{rel}: missing YAML frontmatter opening '---'")
        return None
    end_idx: int | None = None
    for idx in range(1, len(lines)):
        if lines[idx].strip() == "---":
            end_idx = idx
            break
    if end_idx is None:
        errors.append(f"{rel}: missing YAML frontmatter closing '---'")
        return None

    fields: dict[str, str] = {}
    i = 1
    while i < end_idx:
        line = lines[i]
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            i += 1
            continue
        if line[0].isspace():
            errors.append(f"{rel}: unexpected indented frontmatter line {i + 1}: {line!r}")
            i += 1
            continue
        if ":" not in line:
            errors.append(f"{rel}: invalid frontmatter line {i + 1}: {line!r}")
            i += 1
            continue
        key, rest = line.split(":", 1)
        key = key.strip()
        val = rest.strip()
        if val in {"|", ">", "|-", ">-"}:
            block: list[str] = []
            i += 1
            while i < end_idx and (lines[i].startswith((" ", "\t")) or not lines[i].strip()):
                block.append(lines[i].strip())
                i += 1
            fields[key] = " ".join(part for part in block if part).strip()
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in {'"', "'"}:
            val = val[1:-1]
        fields[key] = val
        i += 1

    body = "\n".join(lines[end_idx + 1 :]).strip()
    return fields, body


def _validate_skill_dir(skill_dir: Path, root: Path, errors: list[str]) -> None:
    rel_dir = skill_dir.relative_to(root)
    skill_md = skill_dir / "SKILL.md"
    if not skill_md.exists() and not skill_md.is_symlink():
        errors.append(f"{rel_dir}: missing SKILL.md")
    else:
        text = _ensure_safe_regular_text_file(skill_md, root, errors)
        if text is not None:
            parsed = _parse_frontmatter(text, skill_md.relative_to(root), errors)
            if parsed is not None:
                fields, body = parsed
                unknown = sorted(set(fields) - ALLOWED_SKILL_FRONTMATTER_KEYS)
                if unknown:
                    errors.append(
                        f"{skill_md.relative_to(root)}: unsupported frontmatter key(s): {', '.join(unknown)}"
                    )
                name = fields.get("name", "").strip()
                if not name:
                    errors.append(f"{skill_md.relative_to(root)}: missing frontmatter 'name'")
                elif name != skill_dir.name:
                    errors.append(
                        f"{skill_md.relative_to(root)}: frontmatter name {name!r} != directory {skill_dir.name!r}"
                    )
                if not fields.get("description", "").strip():
                    errors.append(f"{skill_md.relative_to(root)}: missing frontmatter 'description'")
                if not body:
                    errors.append(f"{skill_md.relative_to(root)}: empty Markdown instructions body")

    license_path = skill_dir / "LICENSE"
    if license_path.exists() or license_path.is_symlink():
        _ensure_safe_regular_text_file(license_path, root, errors)

    for child in sorted(skill_dir.rglob("*")):
        if child.is_symlink():
            _ensure_safe_regular_text_file(child, root, errors)
            continue
        if not child.is_file():
            continue
        if child.name in {"SKILL.md", "LICENSE"} and child.parent == skill_dir:
            continue
        if child.suffix == ".json":
            text = _ensure_safe_regular_text_file(child, root, errors)
            if text is not None:
                try:
                    data = json.loads(text)
                except json.JSONDecodeError as exc:
                    errors.append(f"{child.relative_to(root)}: invalid JSON ({exc})")
                else:
                    if not isinstance(data, dict):
                        errors.append(f"{child.relative_to(root)}: expected JSON object")
        elif child.suffix in {".yaml", ".yml", ".md"}:
            _ensure_safe_regular_text_file(child, root, errors)


def _validate_agent_toml(path: Path, root: Path, errors: list[str]) -> None:
    rel = path.relative_to(root)
    text = _ensure_safe_regular_text_file(path, root, errors)
    if text is None:
        return
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        errors.append(f"{rel}: invalid TOML ({exc})")
        return

    unknown = sorted(set(data) - ALLOWED_AGENT_TOML_KEYS)
    if unknown:
        errors.append(
            f"{rel}: disallowed non-declarative key(s) in agent TOML: {', '.join(unknown)}"
        )

    for required in ("name", "description", "developer_instructions"):
        val = data.get(required)
        if not isinstance(val, str) or not val.strip():
            errors.append(f"{rel}: '{required}' must be a non-empty string")

    name = data.get("name")
    if isinstance(name, str) and name.strip():
        if not AGENT_NAME_RE.match(name):
            errors.append(f"{rel}: invalid agent name {name!r}")
        if name != path.stem:
            errors.append(f"{rel}: agent name {name!r} != filename stem {path.stem!r}")

    instructions = data.get("developer_instructions")
    if isinstance(instructions, str) and instructions.lstrip().startswith("#!"):
        errors.append(f"{rel}: developer_instructions cannot start with '#!'")

    for optional in ("model", "model_reasoning_effort"):
        if optional in data:
            val = data[optional]
            if not isinstance(val, str) or not val.strip():
                errors.append(f"{rel}: '{optional}' must be a non-empty string")


def _validate_codex_config(path: Path, root: Path, errors: list[str]) -> None:
    rel = path.relative_to(root)
    text = _ensure_safe_regular_text_file(path, root, errors)
    if text is None:
        return
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        errors.append(f"{rel}: invalid TOML ({exc})")
        return
    mcp_servers = data.get("mcp_servers")
    if mcp_servers is not None:
        if not isinstance(mcp_servers, dict):
            errors.append(f"{rel}: 'mcp_servers' must be a table")
            return
        for server_name, cfg in mcp_servers.items():
            if not isinstance(cfg, dict):
                errors.append(f"{rel}: mcp_servers.{server_name} must be a table")
                continue
            cmd = cfg.get("command")
            if not isinstance(cmd, str) or not cmd.strip():
                errors.append(f"{rel}: mcp_servers.{server_name}.command must be a non-empty string")
            args = cfg.get("args")
            if args is not None and (
                not isinstance(args, list) or not all(isinstance(item, str) for item in args)
            ):
                errors.append(f"{rel}: mcp_servers.{server_name}.args must be a list of strings")


def validate_repo(root: Path = ROOT) -> list[str]:
    errors: list[str] = []

    for skills_base in (root / ".agents" / "skills", root / ".github" / "skills"):
        if skills_base.is_symlink():
            errors.append(f"{skills_base.relative_to(root)}: symlink directory not permitted")
            continue
        if skills_base.is_dir():
            for entry in sorted(skills_base.iterdir()):
                if entry.is_dir():
                    _validate_skill_dir(entry, root, errors)
                elif entry.is_file() or entry.is_symlink():
                    _ensure_safe_regular_text_file(entry, root, errors)

    codex_dir = root / ".codex"
    if codex_dir.is_symlink():
        errors.append(".codex: symlink directory not permitted")
    elif codex_dir.is_dir():
        config_toml = codex_dir / "config.toml"
        if config_toml.exists() or config_toml.is_symlink():
            _validate_codex_config(config_toml, root, errors)
        agents_dir = codex_dir / "agents"
        if agents_dir.is_symlink():
            errors.append(".codex/agents: symlink directory not permitted")
        elif agents_dir.is_dir():
            for entry in sorted(agents_dir.iterdir()):
                if entry.suffix == ".toml":
                    _validate_agent_toml(entry, root, errors)
                else:
                    errors.append(
                        f"{entry.relative_to(root)}: unexpected non-TOML entry in .codex/agents"
                    )

    for agents_md in sorted(root.rglob("AGENTS.md")):
        if any(part in SKIP_SCAN_DIRS for part in agents_md.relative_to(root).parts):
            continue
        _ensure_safe_regular_text_file(agents_md, root, errors)

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    errors = validate_repo(args.root)
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print("check_agent_metadata: all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
