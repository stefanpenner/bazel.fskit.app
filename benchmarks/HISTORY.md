# `bazel.fskit.app` Per-Commit Benchmark History

Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).
Regression budgets enforced by `./scripts/bench.sh --gate` live in [`benchmarks/budgets.json`](budgets.json).
Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus offline Rust TCB microbenchmarks and the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.

## `bazelfs` (FSKit V3) Trend by Commit

| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | TCB `stage` 10k | `bazelfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | 26A428 | 100% | 2.06 ms | 15.8 ms | 69.2 ms | 1.10 / 82 µs | 954 µs | 232 µs | 45.3 ms | — | 73.8 µs | 49.8 ms |
| 2026-12-19 | `5e10816` | 26A428 | 100% | 1.84 ms | 12.3 ms | 59.9 ms | 0.80 / 78 µs | 746 µs | 224 µs | 41.4 ms | — | 55.4 µs | 29.0 ms |
| 2026-12-19 | `0d79d91` | 26A428 | 100% | 1.78 ms | 11.9 ms | 59.0 ms | 1.15 / 81 µs | 750 µs | 230 µs | 28.9 ms | — | 61.6 µs | 26.7 ms |
| 2026-12-19 | `6741708` | 26A428 | 100% | 1.60 ms | 11.7 ms | 59.9 ms | 0.76 / 76 µs | 738 µs | 219 µs | 28.4 ms | 3.5 ms | 64.2 µs | 27.6 ms |
| 2026-12-19 | `06e6169` | 26A428 | 100% | 1.84 ms | 11.6 ms | 67.1 ms | 1.10 / 122 µs | 754 µs | 225 µs | 30.8 ms | 3.9 ms | 55.1 µs | 27.2 ms |
| 2026-12-20 | `71de8f4` | 26A428 | 100% | 2.39 ms | 14.4 ms | 65.4 ms | 1.08 / 84 µs | 735 µs | 225 µs | 28.6 ms | 4.1 ms | 59.9 µs | 31.4 ms |
| 2026-12-21 | `113f792` | 26A428 | 100% | 1.69 ms | 13.4 ms | 59.2 ms | 0.75 / 72 µs | 676 µs | 219 µs | 38.9 ms | 3.5 ms | 62.5 µs | 31.6 ms |
| 2026-12-21 | `d75b3ad` | 26A428 | 100% | 2.09 ms | 15.1 ms | 59.2 ms | 1.08 / 72 µs | 726 µs | 217 µs | 36.0 ms | 4.3 ms | 55.9 µs | 37.4 ms |

## Delta vs Raw APFS (`bazelfs − APFS` & Ratio) by Commit

| Date (UTC) | Commit | `/bin/ls` 15 Δ (ratio) | `find` 10.6k Δ (ratio) | `lstat` 1k warm Δ | `readdir` 500 Δ (ratio) | `unlink` Δ (ratio) | `rmdir` Δ (ratio) | `Stage` 10.5k Δ (speedup) | `bazelfs.sha256` Δ (speedup) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | +0.38 ms (1.23×) | +52.7 ms (4.19×) | -0.55 µs | +742 µs (4.49×) | +232 µs (8.74×) | +182 µs (4.67×) | -722.9 ms (**16.9×**) | -2015 µs (**28.3×**) |
| 2026-12-19 | `5e10816` | +0.39 ms (1.26×) | +48.8 ms (5.39×) | -0.32 µs | +575 µs (4.37×) | +179 µs (7.71×) | +178 µs (4.88×) | -632.4 ms (**16.3×**) | -1739 µs (**32.4×**) |
| 2026-12-19 | `0d79d91` | +0.43 ms (1.32×) | +48.1 ms (5.40×) | +0.13 µs | +588 µs (4.61×) | +186 µs (8.46×) | +187 µs (5.29×) | -578.4 ms (**21.0×**) | -1617 µs (**27.2×**) |
| 2026-12-19 | `6741708` | +0.24 ms (1.18×) | +49.1 ms (5.55×) | -0.27 µs | +572 µs (4.43×) | +180 µs (8.17×) | +177 µs (5.16×) | -519.9 ms (**19.3×**) | -1616 µs (**26.2×**) |
| 2026-12-19 | `06e6169` | +0.35 ms (1.24×) | +53.8 ms (5.04×) | +0.10 µs | +510 µs (3.09×) | +181 µs (7.15×) | +178 µs (4.78×) | -604.6 ms (**20.6×**) | -1672 µs (**31.4×**) |
| 2026-12-20 | `71de8f4` | +1.16 ms (1.94×) | +49.1 ms (4.02×) | -0.08 µs | +487 µs (2.96×) | +166 µs (5.88×) | +175 µs (4.52×) | -686.4 ms (**25.0×**) | -1790 µs (**30.9×**) |
| 2026-12-21 | `113f792` | +0.39 ms (1.30×) | +48.4 ms (5.50×) | -0.25 µs | +509 µs (4.07×) | +179 µs (8.16×) | +176 µs (5.02×) | -564.3 ms (**15.5×**) | -1672 µs (**27.8×**) |
| 2026-12-21 | `d75b3ad` | +0.65 ms (1.45×) | +47.1 ms (4.89×) | -0.09 µs | +554 µs (4.22×) | +169 µs (7.08×) | +172 µs (4.75×) | -630.2 ms (**18.5×**) | -1833 µs (**33.8×**) |

## Latest Commit (`d75b3ad`): `bazelfs` vs Raw APFS (+ TCB / FSKit IPC Breakdown)

> feat+fix(v0.4.1): POSIX/nemesis compliance hardening and opt-in local REAPI v2 cache — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 1048576 / 1048576`

| Operation | `bazelfs` (FSKit V3) | Raw APFS | Δ (`bazelfs − APFS`) | Ratio / Speedup |
|---|---:|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 3.19 / 2.09 ms | 1.95 / 1.45 ms | +0.64 ms | 1.45× |
| `eza -la` top 15 (cold / warm) | 16.97 / 15.08 ms | 11.68 / 10.52 ms | +4.56 ms | 1.43× |
| `/bin/ls` flat 500 (cold / warm) | 6.36 / 4.53 ms | 2.64 / 2.28 ms | +2.26 ms | 1.99× |
| `eza -la` flat 500 (cold / warm) | 100.50 / 54.05 ms | 31.70 / 25.18 ms | +28.87 ms | 2.15× |
| `find` 10634 entries (cold / warm) | 67.3 / 59.2 ms | 15.3 / 12.1 ms | +47.1 ms | 4.89× |
| `lstat` 1k warm | 1.08 µs | 1.16 µs | -0.08 µs | 0.93× |
| `lstat` 1k cold / 10k cold | 71.7 / 73.8 µs | 1.9 / 1.8 µs | +69.8 µs | 38.6× |
| `readdir` 500-entry dir | 726.4 µs | 172.1 µs | +554.3 µs | 4.22× |
| `create + write(128 B)` | 574.7 µs | 57.6 µs | +517.1 µs | 9.97× |
| `mkdir` / `unlink` / `rmdir` | 312.3 / 196.6 / 217.4 µs | 43.8 / 27.8 / 45.7 µs | +171.7 µs (rmdir) | 4.76× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.55 / 0.13 ms (7533 MiB/s) | 0.10 / 0.03 ms (29194 MiB/s) | +0.10 ms | 3.91× |
| Stage 10516 files vs APFS write | 36.0 ms | 666.2 ms | **-630.2 ms** | **18.5× faster** |
| 1 MiB Bazel SHA-256 digest | 55.9 µs (`bazelfs.sha256` xattr) | 1888.8 µs (`read+sha256`) | **-1832.8 µs** | **33.8× faster** |

### Where the Gap to Raw APFS Lives (Rust TCB vs macOS FSKit / gRPC IPC)

| Operation | Rust TCB | macOS FSKit / gRPC IPC | Total `bazelfs` | Raw APFS | TCB Share of `bazelfs` |
|---|---:|---:|---:|---:|---:|
| Cold `lstat` (1 lookup) | 0.09 µs | 71.6 µs | 71.7 µs | 1.9 µs | 0.13% |
| `readdir` 500-entry dir | 16.8 µs | 709.6 µs | 726.4 µs | 172.1 µs | 2.3% |
| Cold `read` 1 MiB (local CAS) | 24.4 µs | 520.6 µs | 545.0 µs | 104.0 µs | 4.5% |
| Stage ~10k files | 4.25 ms | 31.78 ms (gRPC+proxy) | 36.04 ms | 666.22 ms | 11.8% |
