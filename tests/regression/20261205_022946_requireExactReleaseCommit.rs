//! Regression: release validation must not reuse unrelated CI results.
//! Only successful main push runs for the exact release commit are accepted.
//! Deterministic API fixtures exercise failed and mismatched workflow runs.

use std::path::Path;
use std::process::Command;

#[test]
fn requires_exact_release_commit() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = root.join("scripts/tests/test_release_ci.py");

    if !root.join("scripts/check-release.py").is_file() {
        assert!(root.join(".cargo_vcs_info.json").is_file());
        return;
    }

    assert!(script.is_file());

    let python = if cfg!(windows) { "python" } else { "python3" };

    let output = Command::new(python)
        .arg(script)
        .current_dir(root)
        .output()
        .expect("Python is required for release regression validation");

    assert!(
        output.status.success(),
        "release CI regression failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
