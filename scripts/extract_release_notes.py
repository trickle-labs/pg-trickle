#!/usr/bin/env python3
"""Extract the exact version's Markdown release notes from CHANGELOG.md."""

from __future__ import annotations

import argparse
import re
import sys
import uuid
from pathlib import Path


# Accept historical theme headings and Keep a Changelog dated headings.
VERSION_HEADING = re.compile(r"^ {0,3}##[ \t]+\[([^\]\r\n]+)\](?:[ \t].*)?$")
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?")


def extract_release_notes(changelog: str, version: str) -> str:
    """Return one nonempty section, rejecting missing or duplicate versions."""
    if not VERSION.fullmatch(version):
        raise ValueError(f"Expected a version without the v prefix, got {version!r}")

    lines = changelog.splitlines(keepends=True)
    headings: list[tuple[int, str]] = []
    fence: str | None = None
    for index, line in enumerate(lines):
        text = line.rstrip("\r\n")
        match = FENCE.match(text)
        if match:
            marker, rest = match.groups()
            if fence is None:
                fence = marker
            elif marker[0] == fence[0] and len(marker) >= len(fence) and not rest.strip():
                fence = None
            continue
        if fence is None:
            match = VERSION_HEADING.match(text)
            if match:
                headings.append((index, match.group(1)))

    matches = [index for index, (_, label) in enumerate(headings) if label == version]
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one changelog section for {version}; found {len(matches)}")

    section = matches[0]
    start = headings[section][0] + 1
    end = headings[section + 1][0] if section + 1 < len(headings) else len(lines)
    notes = "".join(lines[start:end]).strip("\r\n")
    if not notes.strip():
        raise ValueError(f"Changelog section for {version} is empty")
    return notes


def write_github_output(path: Path, notes: str) -> None:
    """Write multi-line notes without allowing a note to terminate the output."""
    # GitHub's delimiter must not occur on its own line in the value.
    delimiter = f"release_notes_{uuid.uuid4().hex}"
    while delimiter in notes.splitlines():
        delimiter = f"release_notes_{uuid.uuid4().hex}"
    with path.open("a", encoding="utf-8", newline="\n") as output:
        output.write(f"notes<<{delimiter}\n{notes}\n{delimiter}\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--changelog", type=Path, default=Path("CHANGELOG.md"))
    parser.add_argument("--version", required=True, help="Exact version without the v prefix")
    parser.add_argument("--github-output", type=Path, help="Append the notes step output to this file")
    args = parser.parse_args(argv)
    try:
        notes = extract_release_notes(args.changelog.read_text(encoding="utf-8"), args.version)
        if args.github_output is None:
            print(notes)
        else:
            write_github_output(args.github_output, notes)
    except (OSError, UnicodeError, ValueError) as error:
        print(f"extract_release_notes: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
