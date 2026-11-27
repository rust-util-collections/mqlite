//! Capture the actual source revision used to build a benchmark executable.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let result = Command::new("git").args(args).output().ok()?;
    if !result.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&result.stdout).trim().to_owned())
}

fn main() {
    for path in [
        "../src",
        "../Cargo.toml",
        "../Cargo.lock",
        "../.git/HEAD",
        "../.git/packed-refs",
        "src",
        "Cargo.toml",
        "Cargo.lock",
        "score.py",
    ] {
        println!("cargo:rerun-if-changed={path}");
    }
    if let Some(reference) = git(&["symbolic-ref", "HEAD"])
        && let Some(path) = git(&["rev-parse", "--git-path", reference.as_str()])
    {
        println!("cargo:rerun-if-changed={path}");
    }
    let revision = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unavailable".to_owned());
    let state = if git(&["status", "--porcelain", "--untracked-files=normal"])
        .is_some_and(|output| output.is_empty())
    {
        "clean"
    } else {
        "dirty"
    };
    println!("cargo:rustc-env=MQLDB_BENCH_BUILD_REVISION={revision}");
    println!("cargo:rustc-env=MQLDB_BENCH_BUILD_TREE_STATE={state}");
}
