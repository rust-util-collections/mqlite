# Independent-data M3 diagnostics

The stock-layout screen tests a general MMDB option change on the same released engine. It runs against the frozen MMDB-only source revision in the [M3 run record](../m3-acceptance.md). It keeps the configured cache budget constant and checks positive point reads, absent keys and covered scans. Each case generates its requests independently from the release schedule. The larger data set contains one million even primary keys; odd keys between them are guaranteed misses.

From the repository root, set `source` to a checkout at the recorded revision, and use fresh scratch space on the measurement filesystem.

```sh
study=docs/research/m3-diagnostics
scratch=$(mktemp -d /path/to/measurement-volume/mqlite-layout-XXXXXXXX)
python3 "$study/prepare_stock_layout.py" "$source" "$scratch/run"
python3 "$study/run_stock_layout.py" "$scratch/run" --cpus "$affinity"
python3 "$study/summarize_stock_layout.py" "$scratch/run"
```

The source archive contains the library and its dependency lockfile. Use the same CPU affinity for all variants. Results include sampled service-time p99, native and logical cache occupancy, and process memory readings.

Each variant has its own Cargo target directory. The driver checks the running executable's digest and the effective native and logical cache settings, then verifies the closed seed's physical layout before timing. The SST verifier follows MMDB 6.0.5 index handles to uncompressed data blocks and checks checksums, restart positions and the encoded entry sizes. Nonterminal row and secondary-index blocks distinguish the 4 KiB and 8 KiB targets. The verifier reads up to 32 MiB per seed. The summary checks the retained proofs and sample identities again.

The verified four-round comparison and its layout decision are summarized in the [M3 acceptance report](../m3-acceptance.md). Keep generated seed images, trial logs and observations in the external scratch directory.
