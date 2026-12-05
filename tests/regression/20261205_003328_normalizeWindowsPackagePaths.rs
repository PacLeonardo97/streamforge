//! Regression: Windows Cargo package paths use backslashes.
//! Required package files must be recognized on every supported platform.
//! Reproduction uses deterministic Windows and Unix path fixtures.

use std::path::Path;
use std::process::Command;

#[test]
fn normalizes_windows_package_paths() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = root.join("scripts/tests/test_package.py");

    if !root.join("scripts/check-package.py").is_file() {
        assert!(
            root.join(".cargo_vcs_info.json").is_file(),
            "package validator missing from development checkout"
        );
        assert!(root.join("src/lib.rs").is_file());
        assert!(root.join("LICENSE").is_file());
        return;
    }

    assert!(script.is_file(), "package regression script is missing");

    let python = if cfg!(windows) { "python" } else { "python3" };

    let output = Command::new(python)
        .arg(&script)
        .current_dir(root)
        .output()
        .expect("Python is required for package regression validation");

    assert!(
        output.status.success(),
        "package regression failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
