"""Regression tests for cross-platform Cargo package paths."""

import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "package_validator",
    Path(__file__).parents[1] / "check-package.py",
)
package_validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package_validator)


class PackagePathRegression(unittest.TestCase):
    def test_windows_paths(self):
        listed = "LICENSE\nsrc\\lib.rs\nexamples\\local-to-rtp.rs\n"

        self.assertEqual(
            package_validator.normalize_package_paths(listed),
            {"LICENSE", "src/lib.rs", "examples/local-to-rtp.rs"},
        )

    def test_unix_paths(self):
        listed = "LICENSE\nsrc/lib.rs\nexamples/local-to-rtp.rs\n"

        self.assertEqual(
            package_validator.normalize_package_paths(listed),
            {"LICENSE", "src/lib.rs", "examples/local-to-rtp.rs"},
        )

    def test_mixed_paths_and_line_endings(self):
        listed = "LICENSE\r\nsrc\\lib.rs\r\nsrc/rtp/mod.rs\r\n"

        self.assertEqual(
            package_validator.normalize_package_paths(listed),
            {"LICENSE", "src/lib.rs", "src/rtp/mod.rs"},
        )

    def test_forbidden_directories(self):
        listed = ".github\\workflows\\ci.yml\nfuzz\\Cargo.toml\n"

        files = package_validator.normalize_package_paths(listed)

        self.assertTrue(
            all(
                path.startswith((".github/", "fuzz/"))
                for path in files
            )
        )


if __name__ == "__main__":
    unittest.main()
