//! Standalone controlled encoder used only by the existing-output regression.
//! It models refusal with exit zero and deterministic output-publication races.
use std::{env, fs, path::PathBuf, thread, time::Duration};

fn main() {
    let executable = env::current_exe().expect("fixture executable path");
    let directory = executable.parent().expect("fixture directory");
    let mode = fs::read_to_string(directory.join("mode")).expect("fixture mode");
    let args: Vec<_> = env::args_os().skip(1).collect();
    assert!(
        args.iter().any(|arg| arg == "-n"),
        "conversion must retain -n"
    );
    let output = PathBuf::from(args.last().expect("fixture output argument"));
    if mode == "refuse-success" && fs::symlink_metadata(&output).is_ok() {
        eprintln!("File already exists. Exiting.");
        return;
    }
    fs::write(output, b"owned staging bytes").expect("write staging output");
    fs::write(directory.join("ready"), b"ready").expect("signal encoder ready");
    match mode.as_str() {
        "race" => {
            while !directory.join("release").exists() {
                thread::sleep(Duration::from_millis(5));
            }
        }
        "cancel" => loop {
            thread::sleep(Duration::from_secs(1));
        },
        "refuse-success" => (),
        _ => std::process::exit(42),
    }
}
