# `bazel.fskit.app` Per-Commit Benchmark History

Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).
Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.

## `bazelfs` (FSKit V3) Trend by Commit

| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | `devfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | 26A428 | 100% | 2.06 ms | 15.8 ms | 69.2 ms | 1.10 / 82 µs | 954 µs | 232 µs | 45.3 ms | 73.8 µs | 49.8 ms |
| 2026-12-19 | `5e10816` | 26A428 | 100% | 1.84 ms | 12.3 ms | 59.9 ms | 0.80 / 78 µs | 746 µs | 224 µs | 41.4 ms | 55.4 µs | 29.0 ms |
| 2026-12-19 | `0d79d91` | 26A428 | 100% | 1.78 ms | 11.9 ms | 59.0 ms | 1.15 / 81 µs | 750 µs | 230 µs | 28.9 ms | 61.6 µs | 26.7 ms |

## Latest Commit (`0d79d91`): `bazelfs` vs APFS

> perf+fix: Cycle 3 open-unlinked ownership, batch staging, direct read_into, single-RPC ROS & FFI cleanup — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | APFS (native) | Ratio (`bazelfs / APFS`) |
|---|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 2.87 / 1.78 ms | 1.57 / 1.35 ms | 1.32× |
| `eza -la` top 15 (cold / warm) | 14.72 / 11.86 ms | 10.23 / 9.79 ms | 1.21× |
| `/bin/ls` flat 500 (cold / warm) | 3.53 / 2.90 ms | 2.28 / 2.19 ms | 1.33× |
| `eza -la` flat 500 (cold / warm) | 92.92 / 53.53 ms | 30.48 / 24.97 ms | 2.14× |
| `find` 10634 entries (cold / warm) | 68.8 / 59.0 ms | 13.9 / 10.9 ms | 5.40× |
| `lstat` 1k warm | 1.15 µs | 1.02 µs | 1.13× |
| `lstat` 1k cold / 10k cold | 81.4 / 76.4 µs | 1.7 / 1.6 µs | 49.0× |
| `readdir` 500-entry dir | 750.5 µs | 162.9 µs | 4.61× |
| `create + write(128 B)` | 586.0 µs | 54.4 µs | 10.78× |
| `mkdir` / `unlink` / `rmdir` | 316.4 / 210.9 / 230.0 µs | 40.1 / 24.9 / 43.5 µs | 5.29× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.83 / 0.15 ms (6871 MiB/s) | 0.11 / 0.03 ms (31408 MiB/s) | 4.56× |
| Stage 10516 files vs APFS write | 28.9 ms | 607.3 ms | **21.0× faster** |
| 1 MiB Bazel SHA-256 digest | 61.6 µs (`devfs.sha256` xattr) | 1678.7 µs (`read+sha256`) | **27.2× faster** |
