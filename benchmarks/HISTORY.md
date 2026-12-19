# `bazel.fskit.app` Per-Commit Benchmark History

Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).
Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.

## `bazelfs` (FSKit V3) Trend by Commit

| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | `devfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | 26A428 | 100% | 2.06 ms | 15.8 ms | 69.2 ms | 1.10 / 82 µs | 954 µs | 232 µs | 45.3 ms | 73.8 µs | 49.8 ms |
| 2026-12-19 | `5e10816` | 26A428 | 100% | 1.84 ms | 12.3 ms | 59.9 ms | 0.80 / 78 µs | 746 µs | 224 µs | 41.4 ms | 55.4 µs | 29.0 ms |

## Latest Commit (`5e10816`): `bazelfs` vs APFS

> perf+fix: atomic expected remove/rename, non-blocking CoW hydration, names-only readdir — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | APFS (native) | Ratio (`bazelfs / APFS`) |
|---|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 2.94 / 1.84 ms | 1.87 / 1.46 ms | 1.26× |
| `eza -la` top 15 (cold / warm) | 14.63 / 12.33 ms | 10.67 / 10.21 ms | 1.21× |
| `/bin/ls` flat 500 (cold / warm) | 3.59 / 2.98 ms | 2.42 / 2.19 ms | 1.36× |
| `eza -la` flat 500 (cold / warm) | 92.65 / 53.59 ms | 31.20 / 24.55 ms | 2.18× |
| `find` 10634 entries (cold / warm) | 69.0 / 59.9 ms | 14.4 / 11.1 ms | 5.39× |
| `lstat` 1k warm | 0.80 µs | 1.12 µs | 0.71× |
| `lstat` 1k cold / 10k cold | 78.2 / 77.0 µs | 1.8 / 1.7 µs | 44.0× |
| `readdir` 500-entry dir | 745.9 µs | 170.8 µs | 4.37× |
| `create + write(128 B)` | 589.8 µs | 56.7 µs | 10.41× |
| `mkdir` / `unlink` / `rmdir` | 317.7 / 206.2 / 224.4 µs | 40.4 / 26.8 / 46.0 µs | 4.88× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.83 / 0.14 ms (7422 MiB/s) | 0.11 / 0.03 ms (29516 MiB/s) | 3.97× |
| Stage 10516 files vs APFS write | 41.4 ms | 673.8 ms | **16.3× faster** |
| 1 MiB Bazel SHA-256 digest | 55.4 µs (`devfs.sha256` xattr) | 1794.7 µs (`read+sha256`) | **32.4× faster** |
