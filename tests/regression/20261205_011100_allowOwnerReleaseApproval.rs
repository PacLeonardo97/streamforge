//! Regression: the repository owner cannot approve their own release.
//! Manual approval must remain mandatory without requiring another reviewer.
//! Reproduction uses deterministic GitHub environment fixtures.

use std::path::Path;
use std::process::Command;

#[test]
fn allows_owner_release_approval() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = root.join("scripts/tests/test_owner_release.py");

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
        "release regression failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
