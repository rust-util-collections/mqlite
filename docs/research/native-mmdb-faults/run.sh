#!/usr/bin/env bash
set -eu
if [ "$#" -ne 1 ]; then
    echo 'usage: run.sh PATH_TO_MMDB_REPOSITORY' >&2
    exit 2
fi
research=$(cd -- "$(dirname -- "$0")" && pwd)
project=$(cd -- "$research/../../.." && pwd)
scratch=$(mktemp -d /tmp/mqlite-native-fault-repro-XXXXXXXX)
mkdir "$scratch/source" "$scratch/probe" "$scratch/probe/src"
git -C "$1" archive bbfd67e314a799f48863be8ad5bf6819d17f22e8 | tar -x -C "$scratch/source"
(
    cd -- "$scratch/source"
    git apply --unidiff-zero --check "$research/mmdb-wal-test-hooks.patch"
    git apply --unidiff-zero "$research/mmdb-wal-test-hooks.patch"
)
cp "$research/probe.rs" "$scratch/probe/src/main.rs"
cp "$research/Cargo.lock" "$scratch/probe/Cargo.lock"
python3 - "$project" "$scratch" <<'PY'
import json
import pathlib
import sys

project = json.dumps(sys.argv[1])
probe = pathlib.Path(sys.argv[2]) / "probe" / "Cargo.toml"
probe.write_text(f'''[package]
name = "mqlite-mmdb-native-fault-probe"
version = "0.1.0"
edition = "2024"

[dependencies]
mqlite = {{ path = {project}, features = ["mmdb-prototype"] }}
mmdb = {{ version = "=6.0.5", features = ["test-utils"] }}
tempfile = "3"

[patch.crates-io]
mmdb = {{ path = "../source" }}
''')
PY
printf 'Scratch: %s\n' "$scratch"
printf 'mqlite_source=%s\n' "$(git -C "$project" rev-parse HEAD)"
CARGO_TARGET_DIR="$scratch/target" cargo run --locked --offline --manifest-path "$scratch/probe/Cargo.toml"
