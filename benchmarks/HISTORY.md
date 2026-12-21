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
| 2026-12-20 | `71de8f4` | 26A428 | 100% | 2.39 ms | 14.4 ms | 65.4 ms | 1.08 / 84 µs | 735 µs | 225 µs | 28.6 ms | 4.1 ms | 59.9 µs | 31.4 ms |
| 2026-12-21 | `113f792` | 26A428 | 100% | 1.69 ms | 13.4 ms | 59.2 ms | 0.75 / 72 µs | 676 µs | 219 µs | 38.9 ms | 3.5 ms | 62.5 µs | 31.6 ms |

## Delta vs Raw APFS (`bazelfs − APFS` & Ratio) by Commit

| Date (UTC) | Commit | `/bin/ls` 15 Δ (ratio) | `find` 10.6k Δ (ratio) | `lstat` 1k warm Δ | `readdir` 500 Δ (ratio) | `unlink` Δ (ratio) | `rmdir` Δ (ratio) | `Stage` 10.5k Δ (speedup) | `devfs.sha256` Δ (speedup) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | +0.38 ms (1.23×) | +52.7 ms (4.19×) | -0.55 µs | +742 µs (4.49×) | +232 µs (8.74×) | +182 µs (4.67×) | -722.9 ms (**16.9×**) | -2015 µs (**28.3×**) |
| 2026-12-19 | `5e10816` | +0.39 ms (1.26×) | +48.8 ms (5.39×) | -0.32 µs | +575 µs (4.37×) | +179 µs (7.71×) | +178 µs (4.88×) | -632.4 ms (**16.3×**) | -1739 µs (**32.4×**) |
| 2026-12-19 | `0d79d91` | +0.43 ms (1.32×) | +48.1 ms (5.40×) | +0.13 µs | +588 µs (4.61×) | +186 µs (8.46×) | +187 µs (5.29×) | -578.4 ms (**21.0×**) | -1617 µs (**27.2×**) |
| 2026-12-19 | `6741708` | +0.24 ms (1.18×) | +49.1 ms (5.55×) | -0.27 µs | +572 µs (4.43×) | +180 µs (8.17×) | +177 µs (5.16×) | -519.9 ms (**19.3×**) | -1616 µs (**26.2×**) |
| 2026-12-19 | `06e6169` | +0.35 ms (1.24×) | +53.8 ms (5.04×) | +0.10 µs | +510 µs (3.09×) | +181 µs (7.15×) | +178 µs (4.78×) | -604.6 ms (**20.6×**) | -1672 µs (**31.4×**) |
| 2026-12-20 | `71de8f4` | +1.16 ms (1.94×) | +49.1 ms (4.02×) | -0.08 µs | +487 µs (2.96×) | +166 µs (5.88×) | +175 µs (4.52×) | -686.4 ms (**25.0×**) | -1790 µs (**30.9×**) |
| 2026-12-21 | `113f792` | +0.39 ms (1.30×) | +48.4 ms (5.50×) | -0.25 µs | +509 µs (4.07×) | +179 µs (8.16×) | +176 µs (5.02×) | -564.3 ms (**15.5×**) | -1672 µs (**27.8×**) |

## Latest Commit (`113f792`): `bazelfs` vs Raw APFS (+ TCB / FSKit IPC Breakdown)

> perf+fix: Cycle 4 disk-cache CAS promotion, zero-decode StageArtifacts/BatchStat proxy, and TCB hardening — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 1048576 / 1048576`

| Operation | `bazelfs` (FSKit V3) | Raw APFS | Δ (`bazelfs − APFS`) | Ratio / Speedup |
|---|---:|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 3.13 / 1.69 ms | 1.87 / 1.30 ms | +0.39 ms | 1.30× |
| `eza -la` top 15 (cold / warm) | 15.56 / 13.39 ms | 10.15 / 10.01 ms | +3.38 ms | 1.34× |
| `/bin/ls` flat 500 (cold / warm) | 4.42 / 3.51 ms | 2.27 / 2.10 ms | +1.42 ms | 1.68× |
| `eza -la` flat 500 (cold / warm) | 87.42 / 53.42 ms | 32.44 / 24.04 ms | +29.38 ms | 2.22× |
| `find` 10634 entries (cold / warm) | 68.2 / 59.2 ms | 13.9 / 10.8 ms | +48.4 ms | 5.50× |
| `lstat` 1k warm | 0.75 µs | 1.00 µs | -0.25 µs | 0.75× |
| `lstat` 1k cold / 10k cold | 71.8 / 71.3 µs | 1.6 / 1.6 µs | +70.2 µs | 45.2× |
| `readdir` 500-entry dir | 675.6 µs | 166.2 µs | +509.4 µs | 4.07× |
| `create + write(128 B)` | 583.2 µs | 55.4 µs | +527.8 µs | 10.53× |
| `mkdir` / `unlink` / `rmdir` | 327.2 / 203.8 / 219.5 µs | 41.3 / 25.0 / 43.7 µs | +175.7 µs (rmdir) | 5.02× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.71 / 0.14 ms (7296 MiB/s) | 0.09 / 0.03 ms (31110 MiB/s) | +0.11 ms | 4.28× |
| Stage 10516 files vs APFS write | 38.9 ms | 603.2 ms | **-564.3 ms** | **15.5× faster** |
| 1 MiB Bazel SHA-256 digest | 62.5 µs (`devfs.sha256` xattr) | 1734.7 µs (`read+sha256`) | **-1672.2 µs** | **27.8× faster** |

### Where the Gap to Raw APFS Lives (Rust TCB vs macOS FSKit / gRPC IPC)

| Operation | Rust TCB | macOS FSKit / gRPC IPC | Total `bazelfs` | Raw APFS | TCB Share of `bazelfs` |
|---|---:|---:|---:|---:|---:|
| Cold `lstat` (1 lookup) | 0.08 µs | 71.7 µs | 71.8 µs | 1.6 µs | 0.11% |
| `readdir` 500-entry dir | 17.8 µs | 657.8 µs | 675.6 µs | 166.2 µs | 2.6% |
| Cold `read` 1 MiB (local CAS) | 22.2 µs | 692.8 µs | 715.0 µs | 93.0 µs | 3.1% |
| Stage ~10k files | 3.53 ms | 35.39 ms (gRPC+proxy) | 38.92 ms | 603.22 ms | 9.1% |
