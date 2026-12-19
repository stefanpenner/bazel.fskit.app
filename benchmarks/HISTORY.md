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
| 2026-12-19 | `06e6169` | 26A428 | 100% | 1.84 ms | 11.6 ms | 67.1 ms | 1.10 / 122 µs | 754 µs | 225 µs | 30.8 ms | 3.9 ms | 55.1 µs | 27.2 ms |

## Delta vs Raw APFS (`bazelfs − APFS` & Ratio) by Commit

| Date (UTC) | Commit | `/bin/ls` 15 Δ (ratio) | `find` 10.6k Δ (ratio) | `lstat` 1k warm Δ | `readdir` 500 Δ (ratio) | `unlink` Δ (ratio) | `rmdir` Δ (ratio) | `Stage` 10.5k Δ (speedup) | `devfs.sha256` Δ (speedup) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | +0.38 ms (1.23×) | +52.7 ms (4.19×) | -0.55 µs | +742 µs (4.49×) | +232 µs (8.74×) | +182 µs (4.67×) | -722.9 ms (**16.9×**) | -2015 µs (**28.3×**) |
| 2026-12-19 | `5e10816` | +0.39 ms (1.26×) | +48.8 ms (5.39×) | -0.32 µs | +575 µs (4.37×) | +179 µs (7.71×) | +178 µs (4.88×) | -632.4 ms (**16.3×**) | -1739 µs (**32.4×**) |
| 2026-12-19 | `0d79d91` | +0.43 ms (1.32×) | +48.1 ms (5.40×) | +0.13 µs | +588 µs (4.61×) | +186 µs (8.46×) | +187 µs (5.29×) | -578.4 ms (**21.0×**) | -1617 µs (**27.2×**) |
| 2026-12-19 | `6741708` | +0.24 ms (1.18×) | +49.1 ms (5.55×) | -0.27 µs | +572 µs (4.43×) | +180 µs (8.17×) | +177 µs (5.16×) | -519.9 ms (**19.3×**) | -1616 µs (**26.2×**) |
| 2026-12-19 | `06e6169` | +0.35 ms (1.24×) | +53.8 ms (5.04×) | +0.10 µs | +510 µs (3.09×) | +181 µs (7.15×) | +178 µs (4.78×) | -604.6 ms (**20.6×**) | -1672 µs (**31.4×**) |

## Latest Commit (`06e6169`): `bazelfs` vs Raw APFS (+ TCB / FSKit IPC Breakdown)

> bench: track and gate explicit FSKit vs raw APFS deltas and TCB/IPC breakdown — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | Raw APFS | Δ (`bazelfs − APFS`) | Ratio / Speedup |
|---|---:|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 5.20 / 1.84 ms | 1.66 / 1.49 ms | +0.35 ms | 1.24× |
| `eza -la` top 15 (cold / warm) | 13.35 / 11.58 ms | 10.85 / 10.12 ms | +1.47 ms | 1.15× |
| `/bin/ls` flat 500 (cold / warm) | 2.70 / 2.38 ms | 2.51 / 2.40 ms | -0.03 ms | 0.99× |
| `eza -la` flat 500 (cold / warm) | 85.14 / 53.04 ms | 32.56 / 24.53 ms | +28.51 ms | 2.16× |
| `find` 10634 entries (cold / warm) | 89.2 / 67.1 ms | 15.7 / 13.3 ms | +53.8 ms | 5.04× |
| `lstat` 1k warm | 1.10 µs | 0.99 µs | +0.10 µs | 1.10× |
| `lstat` 1k cold / 10k cold | 121.6 / 121.3 µs | 1.6 / 1.5 µs | +120.0 µs | 75.3× |
| `readdir` 500-entry dir | 753.8 µs | 243.9 µs | +509.9 µs | 3.09× |
| `create + write(128 B)` | 610.3 µs | 56.3 µs | +553.9 µs | 10.84× |
| `mkdir` / `unlink` / `rmdir` | 300.1 / 210.4 / 225.0 µs | 41.2 / 29.4 / 47.0 µs | +178.0 µs (rmdir) | 4.78× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.58 / 0.14 ms (7240 MiB/s) | 0.10 / 0.03 ms (31450 MiB/s) | +0.11 ms | 4.31× |
| Stage 10516 files vs APFS write | 30.8 ms | 635.4 ms | **-604.6 ms** | **20.6× faster** |
| 1 MiB Bazel SHA-256 digest | 55.1 µs (`devfs.sha256` xattr) | 1726.8 µs (`read+sha256`) | **-1671.7 µs** | **31.3× faster** |

### Where the Gap to Raw APFS Lives (Rust TCB vs macOS FSKit / gRPC IPC)

| Operation | Rust TCB | macOS FSKit / gRPC IPC | Total `bazelfs` | Raw APFS | TCB Share of `bazelfs` |
|---|---:|---:|---:|---:|---:|
| Cold `lstat` (1 lookup) | 0.09 µs | 121.5 µs | 121.6 µs | 1.6 µs | 0.07% |
| `readdir` 500-entry dir | 17.0 µs | 736.8 µs | 753.8 µs | 243.9 µs | 2.3% |
| Cold `read` 1 MiB (local CAS) | 25.2 µs | 553.8 µs | 579.0 µs | 99.0 µs | 4.4% |
| Stage ~10k files | 3.89 ms | 26.91 ms (gRPC+proxy) | 30.80 ms | 635.43 ms | 12.6% |
