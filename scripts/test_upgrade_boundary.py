import shutil
import tempfile
import unittest
from pathlib import Path

import check_upgrade_boundary as boundary


class UpgradeBoundaryTest(unittest.TestCase):
    def test_packaged_guard_and_bypass(self):
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory)
            guard = boundary.ROOT / "sql" / boundary.NAME
            shutil.copy(guard, package / boundary.NAME)
            boundary.check(package)
            (package / "pg_trickle--0.105.3--0.107.0.sql").write_text("-- bypass\n")
            with self.assertRaisesRegex(ValueError, "boundary-crossing"):
                boundary.check(package)
            (package / "pg_trickle--0.105.3--0.107.0.sql").unlink()
            (package / boundary.NAME).write_text("-- historical edge\n")
            with self.assertRaisesRegex(ValueError, "differs"):
                boundary.check(package)


if __name__ == "__main__":
    unittest.main()
