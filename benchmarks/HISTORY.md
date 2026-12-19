# `bazel.fskit.app` Per-Commit Benchmark History

Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).
Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.

## `bazelfs` (FSKit V3) Trend by Commit

| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | `devfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | 26A428 | 100% | 2.06 ms | 15.8 ms | 69.2 ms | 1.10 / 82 µs | 954 µs | 232 µs | 45.3 ms | 73.8 µs | 49.8 ms |

## Latest Commit (`b76b6f5`): `bazelfs` vs APFS

> bench: add live FSKit vs APFS sc-rs benchmark suite and per-commit tracker — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | APFS (native) | Ratio (`bazelfs / APFS`) |
|---|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 3.09 / 2.06 ms | 2.37 / 1.68 ms | 1.23× |
| `eza -la` top 15 (cold / warm) | 16.81 / 15.79 ms | 13.18 / 13.34 ms | 1.18× |
| `/bin/ls` flat 500 (cold / warm) | 4.42 / 4.21 ms | 3.19 / 3.62 ms | 1.17× |
| `eza -la` flat 500 (cold / warm) | 86.27 / 55.12 ms | 36.01 / 25.59 ms | 2.15× |
| `find` 10634 entries (cold / warm) | 79.1 / 69.2 ms | 16.3 / 16.5 ms | 4.19× |
| `lstat` 1k warm | 1.10 µs | 1.65 µs | 0.67× |
| `lstat` 1k cold / 10k cold | 82.3 / 85.1 µs | 2.1 / 2.0 µs | 39.9× |
| `readdir` 500-entry dir | 954.2 µs | 212.5 µs | 4.49× |
| `create + write(128 B)` | 726.6 µs | 75.7 µs | 9.60× |
| `mkdir` / `unlink` / `rmdir` | 354.1 / 262.4 / 231.9 µs | 43.6 / 30.0 / 49.7 µs | 4.67× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.97 / 0.16 ms (6394 MiB/s) | 0.11 / 0.04 ms (26457 MiB/s) | 4.11× |
| Stage 10516 files vs APFS write | 45.3 ms | 768.2 ms | **17.0× faster** |
| 1 MiB Bazel SHA-256 digest | 73.8 µs (`devfs.sha256` xattr) | 2089.0 µs (`read+sha256`) | **28.3× faster** |
