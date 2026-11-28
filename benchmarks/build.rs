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
        "../.cargo",
        "../rust-toolchain.toml",
        "../rust-toolchain",
        "../.git/HEAD",
        "../.git/packed-refs",
        "src",
        "Cargo.toml",
        "Cargo.lock",
        ".cargo",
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
    println!("cargo:rustc-env=MQLITE_BENCH_BUILD_REVISION={revision}");
    println!("cargo:rustc-env=MQLITE_BENCH_BUILD_TREE_STATE={state}");
    let mut configuration = Vec::new();
    for name in [
        "PROFILE",
        "OPT_LEVEL",
        "DEBUG",
        "TARGET",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_PROFILE_RELEASE_LTO",
        "CARGO_PROFILE_RELEASE_CODEGEN_UNITS",
        "CC",
        "CFLAGS",
        "CXX",
        "CXXFLAGS",
        "CARGO_FEATURE_STORAGE_STUDY",
    ] {
        println!("cargo:rerun-if-env-changed={name}");
        let value = std::env::var(name)
            .unwrap_or_default()
            .replace('\u{1f}', " ");
        configuration.push(format!("{name}={value}"));
    }
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let version = Command::new(rustc)
        .args(["--version", "--verbose"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| {
            String::from_utf8_lossy(&output.stdout)
                .trim()
                .replace('\n', "; ")
        })
        .unwrap_or_else(|| "unavailable".to_owned());
    configuration.push(version);
    println!(
        "cargo:rustc-env=MQLITE_BENCH_BUILD_PROFILE={}",
        std::env::var("PROFILE").unwrap_or_default()
    );
    println!(
        "cargo:rustc-env=MQLITE_BENCH_BUILD_CONFIG={}",
        configuration.join(" | ")
    );
}
