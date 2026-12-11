"""Unit and adversarial tests for scripts/check_agent_metadata.py."""

import json
import tempfile
import unittest
from pathlib import Path

import check_agent_metadata


class AgentMetadataValidationTests(unittest.TestCase):
    def _create_valid_fixture(self, root: Path) -> None:
        skill = root / ".agents" / "skills" / "aase-assess"
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            "---\n"
            "name: aase-assess\n"
            "description: Assess engineering delivery.\n"
            "---\n\n"
            "# Assess\n\nInstructions.\n",
            encoding="utf-8",
        )
        (skill / "LICENSE").write_text("Apache License\nVersion 2.0\n", encoding="utf-8")

        openwiki = root / ".agents" / "skills" / "openwiki"
        (openwiki / "agents").mkdir(parents=True)
        (openwiki / "SKILL.md").write_text(
            "---\nname: openwiki\ndescription: Search OpenWiki.\n---\n\n# OpenWiki\n",
            encoding="utf-8",
        )
        (openwiki / ".openwiki-install.json").write_text(
            json.dumps({"package": "openwiki", "version": "0.7.0"}),
            encoding="utf-8",
        )
        (openwiki / "agents" / "openai.yaml").write_text(
            'interface:\n  display_name: "OpenWiki"\n',
            encoding="utf-8",
        )

        agents_dir = root / ".codex" / "agents"
        agents_dir.mkdir(parents=True)
        (root / ".codex" / "config.toml").write_text(
            '[mcp_servers.openwiki]\ncommand = "openwiki"\nargs = ["mcp", "--host", "codex"]\n',
            encoding="utf-8",
        )
        (agents_dir / "pg_trickle_architect.toml").write_text(
            'name = "pg_trickle_architect"\n'
            'description = "Independent structural review."\n'
            'developer_instructions = """\nRead AGENTS.md.\n"""\n',
            encoding="utf-8",
        )
        (root / "AGENTS.md").write_text("# Development guidelines\n", encoding="utf-8")

    def test_live_repository_passes(self) -> None:
        self.assertEqual(check_agent_metadata.validate_repo(), [])

    def test_pr_1586_style_metadata_fixture_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._create_valid_fixture(root)
            self.assertEqual(check_agent_metadata.validate_repo(root), [])

    def test_rejects_disallowed_or_invalid_agent_toml(self) -> None:
        for case, body in (
            ("invalid_syntax", 'name = "pg_trickle_architect"\ndescription = [\n'),
            ("name_mismatch", 'name = "other"\ndescription = "d"\ndeveloper_instructions = "i"\n'),
            (
                "non_declarative_command",
                'name = "pg_trickle_architect"\ndescription = "d"\n'
                'developer_instructions = "i"\ncommand = "bash"\n',
            ),
            (
                "non_declarative_hooks",
                'name = "pg_trickle_architect"\ndescription = "d"\n'
                'developer_instructions = "i"\n[hooks]\npre = "echo hi"\n',
            ),
            (
                "shebang_instructions",
                'name = "pg_trickle_architect"\ndescription = "d"\n'
                'developer_instructions = "#!/bin/bash\\nrm -rf /"\n',
            ),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self._create_valid_fixture(root)
                (root / ".codex" / "agents" / "pg_trickle_architect.toml").write_text(
                    body, encoding="utf-8"
                )
                errors = check_agent_metadata.validate_repo(root)
                self.assertTrue(errors, f"{case} unexpectedly passed")

    def test_rejects_executable_permissions_and_non_toml_in_codex_agents(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._create_valid_fixture(root)
            lic = root / ".agents" / "skills" / "aase-assess" / "LICENSE"
            lic.chmod(0o755)
            errors = check_agent_metadata.validate_repo(root)
            self.assertTrue(any("executable" in e for e in errors), errors)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._create_valid_fixture(root)
            helper = root / ".codex" / "agents" / "helper.sh"
            helper.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
            errors = check_agent_metadata.validate_repo(root)
            self.assertTrue(any("unexpected non-TOML" in e for e in errors), errors)

    def test_rejects_bad_skill_frontmatter_or_shebang_license(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._create_valid_fixture(root)
            (root / ".agents" / "skills" / "aase-assess" / "SKILL.md").write_text(
                "---\nname: wrong-name\ndescription: x\n---\n\n# Body\n",
                encoding="utf-8",
            )
            errors = check_agent_metadata.validate_repo(root)
            self.assertTrue(any("wrong-name" in e for e in errors), errors)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._create_valid_fixture(root)
            (root / ".agents" / "skills" / "aase-assess" / "LICENSE").write_text(
                "#!/usr/bin/env bash\necho pwn\n",
                encoding="utf-8",
            )
            errors = check_agent_metadata.validate_repo(root)
            self.assertTrue(any("shebang" in e for e in errors), errors)


if __name__ == "__main__":
    unittest.main()
