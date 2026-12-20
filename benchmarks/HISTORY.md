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

## Delta vs Raw APFS (`bazelfs − APFS` & Ratio) by Commit

| Date (UTC) | Commit | `/bin/ls` 15 Δ (ratio) | `find` 10.6k Δ (ratio) | `lstat` 1k warm Δ | `readdir` 500 Δ (ratio) | `unlink` Δ (ratio) | `rmdir` Δ (ratio) | `Stage` 10.5k Δ (speedup) | `devfs.sha256` Δ (speedup) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-19 | `b76b6f5` | +0.38 ms (1.23×) | +52.7 ms (4.19×) | -0.55 µs | +742 µs (4.49×) | +232 µs (8.74×) | +182 µs (4.67×) | -722.9 ms (**16.9×**) | -2015 µs (**28.3×**) |
| 2026-12-19 | `5e10816` | +0.39 ms (1.26×) | +48.8 ms (5.39×) | -0.32 µs | +575 µs (4.37×) | +179 µs (7.71×) | +178 µs (4.88×) | -632.4 ms (**16.3×**) | -1739 µs (**32.4×**) |
| 2026-12-19 | `0d79d91` | +0.43 ms (1.32×) | +48.1 ms (5.40×) | +0.13 µs | +588 µs (4.61×) | +186 µs (8.46×) | +187 µs (5.29×) | -578.4 ms (**21.0×**) | -1617 µs (**27.2×**) |
| 2026-12-19 | `6741708` | +0.24 ms (1.18×) | +49.1 ms (5.55×) | -0.27 µs | +572 µs (4.43×) | +180 µs (8.17×) | +177 µs (5.16×) | -519.9 ms (**19.3×**) | -1616 µs (**26.2×**) |
| 2026-12-19 | `06e6169` | +0.35 ms (1.24×) | +53.8 ms (5.04×) | +0.10 µs | +510 µs (3.09×) | +181 µs (7.15×) | +178 µs (4.78×) | -604.6 ms (**20.6×**) | -1672 µs (**31.4×**) |
| 2026-12-20 | `71de8f4` | +1.16 ms (1.94×) | +49.1 ms (4.02×) | -0.08 µs | +487 µs (2.96×) | +166 µs (5.88×) | +175 µs (4.52×) | -686.4 ms (**25.0×**) | -1790 µs (**30.9×**) |

## Latest Commit (`71de8f4`): `bazelfs` vs Raw APFS (+ TCB / FSKit IPC Breakdown)

> fix(ros): allow 64 MiB messages and add live CAS cap controls — macOS 27.0 (26A428), Apple M4 Pro, `kern.num_vnodes = 263168 / 263168`

| Operation | `bazelfs` (FSKit V3) | Raw APFS | Δ (`bazelfs − APFS`) | Ratio / Speedup |
|---|---:|---:|---:|---:|
| `/bin/ls` top 15 (cold / warm) | 3.47 / 2.39 ms | 1.83 / 1.23 ms | +1.16 ms | 1.94× |
| `eza -la` top 15 (cold / warm) | 20.90 / 14.36 ms | 11.39 / 10.31 ms | +4.04 ms | 1.39× |
| `/bin/ls` flat 500 (cold / warm) | 4.00 / 3.46 ms | 2.10 / 1.69 ms | +1.77 ms | 2.05× |
| `eza -la` flat 500 (cold / warm) | 94.48 / 54.13 ms | 32.00 / 23.49 ms | +30.64 ms | 2.30× |
| `find` 10634 entries (cold / warm) | 72.4 / 65.4 ms | 17.4 / 16.3 ms | +49.1 ms | 4.02× |
| `lstat` 1k warm | 1.08 µs | 1.16 µs | -0.08 µs | 0.93× |
| `lstat` 1k cold / 10k cold | 84.4 / 78.2 µs | 1.8 / 1.9 µs | +82.6 µs | 45.8× |
| `readdir` 500-entry dir | 734.7 µs | 248.0 µs | +486.7 µs | 2.96× |
| `create + write(128 B)` | 602.2 µs | 59.3 µs | +542.9 µs | 10.15× |
| `mkdir` / `unlink` / `rmdir` | 316.7 / 199.5 / 225.2 µs | 39.8 / 34.0 / 49.8 µs | +175.4 µs (rmdir) | 4.52× (rmdir) |
| `read` 1 MiB (cold / warm) | 0.62 / 0.14 ms (7321 MiB/s) | 0.10 / 0.04 ms (28221 MiB/s) | +0.10 ms | 3.91× |
| Stage 10516 files vs APFS write | 28.6 ms | 715.0 ms | **-686.4 ms** | **25.0× faster** |
| 1 MiB Bazel SHA-256 digest | 59.9 µs (`devfs.sha256` xattr) | 1849.6 µs (`read+sha256`) | **-1789.8 µs** | **30.9× faster** |

### Where the Gap to Raw APFS Lives (Rust TCB vs macOS FSKit / gRPC IPC)

| Operation | Rust TCB | macOS FSKit / gRPC IPC | Total `bazelfs` | Raw APFS | TCB Share of `bazelfs` |
|---|---:|---:|---:|---:|---:|
| Cold `lstat` (1 lookup) | 0.09 µs | 84.3 µs | 84.4 µs | 1.8 µs | 0.11% |
| `readdir` 500-entry dir | 16.9 µs | 717.8 µs | 734.7 µs | 248.0 µs | 2.3% |
| Cold `read` 1 MiB (local CAS) | 26.1 µs | 591.9 µs | 618.0 µs | 103.0 µs | 4.2% |
| Stage ~10k files | 4.13 ms | 24.49 ms (gRPC+proxy) | 28.62 ms | 714.98 ms | 14.4% |
