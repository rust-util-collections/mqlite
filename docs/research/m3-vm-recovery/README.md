# Simulated power-loss recovery

Use a dedicated guest and a volatile block-device model to exercise lost acknowledgments, explicit rollbacks and recovery on two independent copies of each cut image. [Verified outcomes and limitations](../release-verification.md#recovery-and-consistency-evidence)

## Audit the records

From the repository root, the first command independently checks the 12 durable journals, all 24 exports, the cut-point records, dirty-sector loss and totals. The second exercises the journal, verifier and NBD protocol against small local fixtures. Set `MQLITE_M3_PROBE` to a compiled probe binary to include the live application smoke tests.

```sh
python3 docs/research/m3-vm-recovery/audit_trial_set.py /path/to/captured/results
python3 -m unittest discover -s docs/research/m3-vm-recovery -p 'test_*.py'
```

The verifier reads `summary.json`, `reopen-timing.json` and `records.tar.gz` from the supplied results directory. New runs also record the initial image SHA-256 and the QEMU drive path separately for each reopen. The original 12-cut run used two consecutive opens of the same recovery copy. Keep the cut images and exported journals in the external experiment directory.

## Reproduce in a disposable VM

1. In a fresh checkout of the tested engine revision, copy `m3_receipt_probe.rs` and `reopen_timing.rs` from this directory into `benchmarks/examples/`. Build with `cargo build --release --locked --manifest-path benchmarks/Cargo.toml --example m3_receipt_probe --example reopen_timing`. Copy the fixture executable into a fresh private scratch directory as `probe`. The timing executable is used only after the recovery tests.
2. On the separate VM host, place the scripts, guest `init`, a bootable test kernel named `kernel`, a static BusyBox named `busybox`, and the guest-compatible runtime libraries under `lib64/` in that directory. The tested kernel includes initramfs, devtmpfs, ext4, virtio-pci, virtio-blk and 8250 serial. Run `sh build-initrd.sh`. The two serial connections separate guest diagnostics from the application protocol. The controller requires QEMU, Python 3.11+, cpio and gzip.
3. In that fresh directory prepare a **new regular test image** named `blank.raw` (128 MiB) with an empty ext4 filesystem. Copy it as `preflight.raw`. Run `python3 vm_trials.py handshake REVISION` to check the serial interface, then `python3 vm_trials.py run REVISION --rounds 3`. Use the 40-digit source commit as REVISION. Each case copies the blank image and opens a private NBD server. The script preserves every cutpoint disk image and two SQL exports.
4. For optional reopen-only timing, add `reopen_timing` to the initramfs as `/timing-probe` and a guest init case that runs `/timing-probe /mnt/db "$run" "$revision" >&3` for `m3mode=timing`. Rebuild the initramfs. Then run `python3 profile_reopens.py`. It verifies the hash of each original cut image, makes a fresh working copy and checks the recovered marker and integrity counts against the first export.
