<p align="center">
  <img src="assets/icon.png" width="112" height="112" alt="bazel.fskit.app icon" />
</p>

<h1 align="center">bazel.fskit.app</h1>

<p align="center">
  A native Apple <strong>FSKit V3</strong> filesystem for Bazel 9+'s <code>--experimental_remote_output_service</code>.<br />
  No kexts. No macFUSE. No loopback NFS.
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/worktrees-cas-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/worktrees-cas-light.svg">
    <img alt="Multiple git worktrees sharing one FSKit V3 mount and one SHA-256-verified local CAS with lazy remote hydration" src="assets/worktrees-cas-light.svg" width="960">
  </picture>
</p>

---

## What it does

**bazel.fskit.app** mounts one content-addressed virtual filesystem at `~/.bazel/mnt` and backs every worktree's `bazel-out/` with a single SHA-256-verified local blob store (`~/.bazel/cas/blobs`):

- **Zero-byte staging** — remote cache hits materialize as RAM metadata pointers (`StageArtifacts`); files appear immediately in `bazel-bin/` with real sizes and permissions, and bytes are fetched via REv2 `ByteStream/Read` only if a process actually `read()`s them.
- **Deduplicated across worktrees** — every git worktree shares `~/.bazel/cas/blobs/` (raw/uncompressed for zero-copy macOS page-cache reads, LRU-evicted at a configurable cap, default `25 GiB`).
- **Zero-read hashing (`bazelfs.sha256`)** — Bazel reads 32-byte SHA-256 digests straight from the xattr (`~60 µs`) instead of reading and hashing files on disk.
- **Bounded memory & zero indexer churn** — small dirty writes stay in RAM up to `1 MiB`/file (`1 GiB` global cap) before spilling to APFS; the mount defaults to `-o nobrowse` with `/.fseventsd/no_log` and `/.metadata_never_index` markers, and evicts idle views automatically.
- **Native macOS UX** — instant menu bar app with live CAS cap/GC controls, upgrade remount prompts, a built-in SRE Golden-4 dashboard, Prometheus metrics, and automatic signed [Sparkle 2](https://sparkle-project.org/) updates.

## Performance

Measured on Apple M4 Pro, macOS 27.0, Bazel 9.3.3 (`sc-rs` 30-crate Rust workspace, ~17 worktrees). Full per-commit history in [`benchmarks/HISTORY.md`](benchmarks/HISTORY.md).

| Metric | Plain APFS | `bazel.fskit.app` (FSKit V3) | Notes |
|---|---:|---:|---|
| **Multi-worktree `bazel-out/` disk** (~17 worktrees) | **57 GB** | **0.3–4.8 GB** | Lazy hydration + cross-worktree SHA-256 dedup (`25 GiB` default LRU cap) |
| **Network bytes fetched for untouched outputs** | 100% / worktree | **0 B** | **99–100%** avoided (`154.5 GiB` saved in 65 min) |
| **Stage 10,516 files** vs APFS write | 715.0 ms | **28.6 ms** | **25.0× faster** (`4.1 ms` Rust TCB + `24.5 ms` gRPC/proxy) |
| **1 MiB Bazel SHA-256 digest** | 1,850 µs | **59.9 µs** | **30.9× faster** via `bazelfs.sha256` xattr |
| **Warm `lstat`** (1k files) | 1.16 µs | **1.08 µs** | Kernel vnode cache parity |
| **Incremental edit → rebuild → test** | ~1.6 s | **1.36–1.58 s** | `InitialOutputPathContents` skips clean tree scans |
| **Clean 542-action remote-cache build** | 21.4 s | **27.8 s** | **7.3 s** warm analysis (`+6.4 s` cold) |
| **`readdir` 500-entry dir** | 248 µs | **735 µs** | ObjC fast-pack (`16.9 µs` Rust TCB; rest is FSKit IPC) |
| **AppleDouble `._*` / `sudo` / sleep hangs** | No / No / No | **No / No / No** | Loopback NFSv3 requires `sudo`, emits `._*`, and hangs on sleep (see `bb_clientd` / NFSv4 below) |

### Why FSKit V3 instead of `bb_clientd` (NFSv4)?

[`bb_clientd`](https://github.com/buildbarn/bb-clientd) solves the same Bazel Remote Output Service problem on macOS using an embedded loopback NFSv4 server. NFSv4 improves on NFSv3 with compound RPCs and optional `namedattr` support (disabled by default in macOS `mount_nfs`), but still routes calls through macOS's network NFS client, XDR marshaling, attribute revalidation, and stateless file-handle lifetimes.

- **Choose `bazel.fskit.app`** on Apple Silicon macOS 27.0+ (Bazel 9.3+) for direct kernel-to-userspace FSKit V3 calls, `XattrHandler` digest reads (`~60 µs` for `bazelfs.sha256`, zero `._*` AppleDouble files), exact kernel vnode reclamation, a small `#![forbid(unsafe_code)]` Rust core, and a signed Mac menu bar app with a short JSON config.
- **Choose `bb_clientd`** if you need Linux (FUSE), older macOS releases, hardlinks, browseable `cas/`/`scratch/` trees, or a full gRPC caching proxy.

### Trade-offs

- **Cold clean builds with huge symlink trees:** FSKit V3 pays `~320–500 µs` per `symlink()` over XPC (vs `~75 µs` on APFS). Passing `build --nobuild_runfile_links` in `~/.bazelrc` drops a 20,835-symlink runfiles tree from `13.8 s` to `475 ms` (`bazel run`/`test` still build runfiles on demand).
- **XNU negative-dentry busting & `kern.maxvnodes`:** FSKit V3 has no `-o nonegnamecache` flag yet, so the host proxy busts negative dentries per staged file (`0.66 ms` p50 idle). On 5+ concurrent worktrees, macOS's default `263,168` global vnode limit can saturate and slow FSKit ~6×; `bazel.fskit --status` flags this live, and `sudo sysctl -w kern.maxvnodes=1048576` eliminates it on 32–128 GB Macs.
- **Remote cache required, single endpoint per mount, no hardlinks:** Bazel requires `--remote_cache` or `--remote_executor` (works with BuildBuddy, NativeLink, Buildbarn, EngFlow, `bazel-remote`, including mTLS). Pass `--config=apfs` for offline or local-only repos. Hardlinks return `ENOTSUP`; unmounting drops ephemeral views while `~/.bazel/cas/blobs/` persists.

## Install

Requires macOS 27.0+ (Apple Silicon) and Bazel 9.3+ with an REv2 remote cache.

### Download the app

1. Download `bazel.fskit-<version>-arm64.zip` from [GitHub Releases](https://github.com/stefanpenner/bazel.fskit.app/releases) (Developer ID signed & notarized).
2. Unzip and move **bazel.fskit.app** to `/Applications`.

### Or build from source

Requires Xcode 27+, Rust (`cargo`), and `xcodegen`:

```bash
git clone https://github.com/stefanpenner/bazel.fskit.app.git
cd bazel.fskit.app
./scripts/deploy.sh
```

### 1. Enable the FSKit extension (once)

Open **System Settings → General → Login Items & Extensions → By Category → File System Extensions → `(i)`** and enable **`bazel.fskit.app`**.

*(Use **By Category**, not **By App** — macOS's By App sheet currently fails with `EPERM` for third-party FSKit modules.)*

### 2. Configure remote cache

Create `~/.bazel/cas/config.json` (`chmod 600`; see [`examples/config.json.example`](examples/config.json.example)):

```json
{
  "mount_root": "~/.bazel/mnt",
  "listen_port": 8980,
  "ros_port": 8981,
  "metrics_port": 9108,
  "remote_cache": "grpcs://remote.buildbuddy.io",
  "header_key": "x-buildbuddy-api-key",
  "header_val": "<your-api-key>",
  "tls_ca": "/etc/ssl/cert.pem"
}
```

### 3. Start the service

```bash
/Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --serve
```

To run automatically at login, copy [`examples/app.fskit.bazel.plist.example`](examples/app.fskit.bazel.plist.example) to `~/Library/LaunchAgents/app.fskit.bazel.plist` and load it:

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/app.fskit.bazel.plist
```

`--serve` mounts the volume again when it is lost, with a delay from 5 s to 300 s after failures. Any unmount that the host did not make counts as lost. A volume that is still listed but no longer answers is not detected: use **Remount** in the menu. The host never unmounts a volume on its own. To keep the volume unmounted, create the hold file, then unmount:

```bash
touch ~/.bazel/cas/mount-hold && umount ~/.bazel/mnt
```

Delete `~/.bazel/cas/mount-hold` to let the host mount again.

### 4. Enable in `~/.bazelrc`

```bazelrc
startup --unix_digest_hash_attribute_name=bazelfs.sha256
build --experimental_remote_output_service=grpc://127.0.0.1:8980
build --experimental_remote_output_service_output_path_prefix=/Users/<you>/.bazel/mnt
build --nobuild_runfile_links

# Opt-out for offline or local-only repos
build:offline --experimental_remote_output_service=
build:apfs --experimental_remote_output_service=
```

### Experimental: Local-only mode without RBE (opt-in)

`bazel.fskit.app` includes an **experimental, opt-in** local REAPI v2 cache (`Capabilities`, `CAS`, `ActionCache`, `ByteStream`) on the same `:8980` port so multi-worktree / offline builds can share `~/.bazel/cas/blobs` over FSKit without an external cloud cache or `bazel-remote`:

- Enable via `--experimental-local-reapi`, `BAZELFS_EXPERIMENTAL_LOCAL_REAPI=1`, or `"experimental_local_reapi": true` in `~/.bazel/cas/config.json` (disabled by default).
- Point Bazel at the local port for both flags (no `--remote_executor` needed):
  ```bazelrc
  build:local-fskit --remote_cache=grpc://127.0.0.1:8980
  build:local-fskit --experimental_remote_output_service=grpc://127.0.0.1:8980
  build:local-fskit --experimental_remote_output_service_output_path_prefix=/Users/<you>/.bazel/mnt
  build:local-fskit --nobuild_runfile_links
  ```
- **When to use it:** Multi-worktree / multi-agent local builds or offline work where sharing deduplicated `bazel-out/` views matters. For single-worktree cold local builds, plain APFS + `--disk_cache` avoids FSKit IPC overhead. Active mounted views pin their CAS blobs against LRU eviction, and `GetActionResult` validates CAS completeness before serving any hit.

Verify on any build:

```bash
readlink -f bazel-out
# -> /Users/<you>/.bazel/mnt/<output_base_id>_<epoch>_1
```

## Dashboard, Menu Bar & Controls

| Interface | Location / Command | Purpose |
|---|---|---|
| **SRE Dashboard** | Menu Bar → **Open Metrics Dashboard** (`⌘M`) | Live Four Golden Signals, rate/bandwidth charts, log-scale p50–p99 latency whiskers, saturation meters, raw metrics inspector |
| **Menu Bar App** | Automatic under `--serve` (`BAZELFS_NO_MENUBAR=1` to disable) | Status & hit rate, live **CAS Cache Cap** (`10–200 GiB` / `Custom…`), **Run GC**, **Remount Volume…** (`⌘R`), automatic upgrade remount prompt |
| **Terminal Status** | `bazel.fskit --status` | Golden-4 snapshot, live RSS, `kern.num_vnodes` saturation warning |
| **Prometheus / Health** | `bazel.fskit --metrics` · `/metrics` · `/healthz` | Standard Prometheus `0.0.4` exposition & `200`/`503` health check |
| **Live CAS Controls** | Menu Bar or `POST /config/cas-cap?gib=<1..1024>` · `POST /config/gc` | Persists to `~/.bazel/cas/cas-cap-gib` and immediately triggers LRU GC when shrinking |

### Environment Overrides

| Variable | Default | Purpose |
|---|---|---|
| `BAZELFS_CAS_MAX_BYTES` | `25 GiB` (or `cas-cap-gib`) | Hard CAS disk LRU cap (overrides menu/HTTP cap) |
| `BAZELFS_DIRTY_MEM_MIB` | `1024` (`1 GiB`) | Global in-RAM dirty buffer cap before APFS spill |
| `BAZELFS_NEG_ENTRIES_CAP` | `2097152` (`2M`) | FIFO negative-dentry tracker capacity |
| `BAZELFS_MAX_VIEWS` | `16` | Active view ceiling before idle stale-view eviction (30m idle / 6h TTL) |
| `BAZELFS_NO_REMOUNT_PROMPT` | `0` | Set `1` to suppress the post-upgrade remount alert |
| `BAZELFS_NO_AUTO_UPDATE` | `0` | Set `1` to disable Sparkle 2 background update checks |
| `BAZELFS_EXPERIMENTAL_LOCAL_REAPI` | `0` | Set `1` to enable the experimental opt-in local REAPI v2 cache on `listen_port` |
| `BAZELFS_REAPI_AC_MAX_ENTRIES` | `50000` | Max persisted `ActionCache` entries under `~/.bazel/cas/action_cache` |

## Architecture & Docs

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/architecture-light.svg">
    <img alt="bazel.fskit.app architecture showing host ROS proxy, sandboxed BazelFSExtension FSKit V3 module, and minimal Rust TCB" src="assets/architecture-light.svg" width="960">
  </picture>
</p>

- [`SPEC.md`](SPEC.md) — protocol and filesystem specification
- [`REVIEW_PACK.md`](REVIEW_PACK.md) — ~10-minute Rust TCB security & correctness review guide
- [`benchmarks/HISTORY.md`](benchmarks/HISTORY.md) — per-commit FSKit vs APFS benchmark history
- [`examples/`](examples/) — config and LaunchAgent templates
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — development, testing, and release workflow (`./scripts/release.sh`)

## License

MIT
