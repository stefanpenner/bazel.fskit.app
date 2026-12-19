# `bazel.fskit.app` Per-Commit Benchmark History

Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).
Regression budgets enforced by `./scripts/bench.sh --gate` live in [`benchmarks/budgets.json`](budgets.json).
Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus offline Rust TCB microbenchmarks and the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.

## `bazelfs` (FSKit V3) Trend by Commit

| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | TCB `stage` 10k | `devfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | 26A428 | 100% | 2.06 ms | 15.8 ms | 69.2 ms | 1.10 / 82 µs | 954 µs | 232 µs | 45.3 ms | — | 73.8 µs | 49.8 ms |
| 2026-12-19 | `5e10816` | 26A428 | 100% | 1.84 ms | 12.3 ms | 59.9 ms | 0.80 / 78 µs | 746 µs | 224 µs | 41.4 ms | — | 55.4 µs | 29.0 ms |
| 2026-12-19 | `0d79d91` | 26A428 | 100% | 1.78 ms | 11.9 ms | 59.0 ms | 1.15 / 81 µs | 750 µs | 230 µs | 28.9 ms | — | 61.6 µs | 26.7 ms |
| 2026-12-19 | `6741708` | 26A428 | 100% | 1.60 ms | 11.7 ms | 59.9 ms | 0.76 / 76 µs | 738 µs | 219 µs | 28.4 ms | 3.5 ms | 64.2 µs | 27.6 ms |

## Latest Commit (`6741708`): `bazelfs` vs APFS

> bench: add offline CI TCB scaling gate and live --gate regression budgets — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | APFS (native) | Ratio (`bazelfs / APFS`) |
|---|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 2.87 / 1.60 ms | 1.71 / 1.36 ms | 1.18× |
| `eza -la` top 15 (cold / warm) | 12.42 / 11.74 ms | 10.14 / 9.27 ms | 1.27× |
| `/bin/ls` flat 500 (cold / warm) | 3.46 / 2.91 ms | 2.32 / 2.07 ms | 1.40× |
| `eza -la` flat 500 (cold / warm) | 82.38 / 52.65 ms | 31.69 / 24.03 ms | 2.19× |
| `find` 10634 entries (cold / warm) | 70.3 / 59.9 ms | 13.4 / 10.8 ms | 5.55× |
| `lstat` 1k warm | 0.76 µs | 1.03 µs | 0.73× |
| `lstat` 1k cold / 10k cold | 75.6 / 73.1 µs | 1.6 / 1.5 µs | 47.4× |
| `readdir` 500-entry dir | 738.3 µs | 166.8 µs | 4.43× |
| `create + write(128 B)` | 593.0 µs | 53.0 µs | 11.19× |
| `mkdir` / `unlink` / `rmdir` | 329.1 / 205.4 / 219.2 µs | 38.3 / 25.2 / 42.5 µs | 5.16× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.60 / 0.14 ms (7266 MiB/s) | 0.09 / 0.03 ms (33199 MiB/s) | 4.60× |
| Stage 10516 files vs APFS write | 28.4 ms | 548.3 ms | **19.3× faster** |
| 1 MiB Bazel SHA-256 digest | 64.2 µs (`devfs.sha256` xattr) | 1680.2 µs (`read+sha256`) | **26.2× faster** |
