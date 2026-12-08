"""Behavioral checks for exclusively owned backend release candidates."""
import importlib.util
from pathlib import Path
import tempfile
import tomllib
import unittest

spec = importlib.util.spec_from_file_location(
    "backend_release", Path(__file__).parents[1] / "prepare-backend-release.py"
)
backend = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backend)


class BackendCandidateTests(unittest.TestCase):
    def source(self, root, name):
        directory = root / name
        directory.mkdir()
        manifest = f'[package]\nname = "{name}"\nversion = "0.7.0"\nlicense = "Apache-2.0"\n'
        manifest += '[features]\ndefault = []\n'
        if name == "librqbit":
            manifest += '[lib]\nname = "librqbit"\n[dependencies.librqbit-utp]\nversion = "0.7"\n'
            (directory / "STREAMFORGE-MODIFICATIONS.md").write_text("Original engine modifications\n")
        (directory / "Cargo.toml").write_text(manifest)
        (directory / "LICENSE").write_text("Original Apache license and attribution\n")
        (directory / "src").mkdir()
        (directory / "src/lib.rs").write_text("// Original source\n")
        if name == "librqbit-utp":
            for relative, old, _ in backend.UTP_FIXES:
                path = directory / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(old)
        return directory

    def test_preserves_source_license_features_and_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            engine = self.source(root, "librqbit")
            utp = self.source(root, "librqbit-utp")
            output = root / "candidates"
            provenance = backend.prepare(output, engine, utp, verify_revision=False)
            self.assertEqual(len(provenance["packages"]), 2)
            candidate = output / "streamforge-librqbit"
            self.assertEqual((candidate / "LICENSE").read_bytes(), (engine / "LICENSE").read_bytes())
            self.assertEqual((candidate / "src/lib.rs").read_bytes(), (engine / "src/lib.rs").read_bytes())
            manifest = tomllib.loads((candidate / "Cargo.toml").read_text())
            self.assertEqual(manifest["dependencies"]["librqbit-utp"], {
                "package": "streamforge-librqbit-utp", "version": "=0.7.0"
            })
            self.assertEqual(manifest["features"], {"default": []})
            for relative, old, new in backend.UTP_FIXES:
                self.assertEqual((utp / relative).read_text(), old)
                self.assertEqual((output / "streamforge-librqbit-utp" / relative).read_text(), new)
            self.assertTrue((candidate / "STREAMFORGE-PROVENANCE.json").is_file())
            self.assertEqual((engine / "Cargo.toml").read_text().splitlines()[1], 'name = "librqbit"')
            before = (output / "PROVENANCE.json").read_bytes()
            with self.assertRaises(backend.CandidateError):
                backend.prepare(output, engine, utp, verify_revision=False)
            self.assertEqual((output / "PROVENANCE.json").read_bytes(), before)

    def test_metrics_dependency_remains_feature_isolated(self):
        original = '\n'.join([
            '[package]', 'name = "librqbit-utp"', 'version = "0.7.0"',
            'license = "Apache-2.0"', '[features]', 'default = []',
            'export-metrics = ["metrics"]', 'per-connection-metrics = ["metrics"]',
            '[dependencies]', 'metrics = { version = "0.24", optional = true }',
            'lazy_static = "1.5.0"',
        ])
        candidate = tomllib.loads(backend.transform_manifest(original, "utp"))
        self.assertEqual(candidate["features"]["default"], [])
        self.assertEqual(candidate["features"]["export-metrics"], ["metrics", "dep:lazy_static"])
        self.assertTrue(candidate["dependencies"]["lazy_static"]["optional"])

    def test_rejects_symlink_source_before_creating_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            engine = self.source(root, "librqbit")
            utp = self.source(root, "librqbit-utp")
            try:
                (engine / "linked.rs").symlink_to(engine / "src/lib.rs")
            except OSError as error:
                self.skipTest(f"OS does not permit symlink creation: {error}")
            with self.assertRaises(backend.CandidateError):
                backend.prepare(root / "output", engine, utp, verify_revision=False)
            self.assertFalse((root / "output").exists())

    def test_rejects_missing_attribution_and_nested_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            engine = self.source(root, "librqbit")
            utp = self.source(root, "librqbit-utp")
            with self.assertRaises(backend.CandidateError):
                backend.prepare(engine / "nested", engine, utp, verify_revision=False)
            (engine / "STREAMFORGE-MODIFICATIONS.md").unlink()
            with self.assertRaises(backend.CandidateError):
                backend.prepare(root / "output", engine, utp, verify_revision=False)
            self.assertFalse((root / "output").exists())

    def test_rejects_non_registry_sources_and_inheritance(self):
        for source in ({"path": "../other"}, {"git": "https://example.invalid/repo"}, {"workspace": True}):
            with self.subTest(source=source), self.assertRaises(backend.CandidateError):
                backend.validate_manifest({"target": {"cfg(windows)": {"build-dependencies": {"dependency": source}}}})
        for key in ("workspace", "patch", "replace"):
            with self.subTest(key=key), self.assertRaises(backend.CandidateError):
                backend.validate_manifest({key: {}})
