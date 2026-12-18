<p align="center">
  <img src="assets/icon.png" width="112" height="112" alt="bazel.fskit.app icon" />
</p>

<h1 align="center">bazel.fskit.app</h1>

<p align="center">
  An Apple <strong>FSKit V3</strong> (macOS 27.0+) filesystem for Bazel 9+'s <code>--experimental_remote_output_service</code>.
</p>

It mounts a single content-addressed virtual filesystem at `~/.bazel/mnt` (configurable) and backs every worktree's `bazel-out/` with one shared, SHA-256-verified local blob store (`~/.bazel/cas/blobs`).

No kexts. No macFUSE. No loopback NFS.

---

## Why

If you run Bazel on macOS with a remote cache or RBE—especially with multiple git worktrees—APFS `bazel-out/` trees hurt in three ways:

1. **Disk blowup across worktrees.** Every git worktree gets its own Bazel output base and its own full copy of `bazel-out/`. In a 30-crate Rust workspace (`sc-rs`) with ~17 worktrees, APFS `bazel-out/` directories hit **57 GB** of mostly identical `.rlib`s, `.rmeta`s, and binaries.
2. **You pay to download and write bytes you never read.** `--remote_download_minimal` keeps files off disk, but then `bazel-bin/` is empty for local tools, debuggers, IDEs, and scripts. `--remote_download_toplevel` makes `bazel-bin/` work, but forces Bazel to eagerly download and write every toplevel binary/library in every worktree.
3. **Repeated hashing and cache-miss churn.** Bazel has to read and SHA-256 local files to verify outputs and compute action inputs.

`bazel.fskit.app` implements Bazel's `BazelOutputService` gRPC protocol directly on top of a native macOS FSKit V3 mount:
- Remote cache hits are staged as metadata pointers in RAM (`StageArtifacts`)—**0 bytes downloaded** during the build.
- Every file is immediately visible in `bazel-bin/` with its real size, permissions, and `devfs.sha256` extended attribute.
- Bytes are fetched over TLS REv2 `ByteStream/Read` only when a process actually `read()`s the file, verified by SHA-256, and persisted once in `~/.bazel/cas/blobs/`.

---

## Impact (measured on `sc-rs`, Apple M4 Pro, macOS 27.0, Bazel 9.3.3)

| Metric | Plain APFS (`bazel-out/`) | `bazel.fskit.app` |
|---|---:|---:|
| Multi-worktree `bazel-out/` disk (~17 worktrees) | **57 GB** (accumulated) | **65–284 MB** shared CAS (~200–650× less) |
| Multi-crate build (`starlift-cli` + `analysis` + `facts`, 1,980 files / 924 MiB logical) | **142 MB** written per worktree | **15 MB** fetched (65 MB after running the 50 MB CLI binary); **0 B** on other worktrees |
| Network bytes fetched for untouched outputs | All toplevel outputs downloaded per worktree | **0 B** |
| Incremental edit → rebuild → test (`InitialOutputPathContents`) | ~1.6 s | **1.36–1.55 s** |
| Clean 542-action remote-cache build (`starlift-analysis`, `--disk_cache=`) | **21.4 s** (`CP 2.3 s`) | **30.7 s** (`CP 5.0 s`; **7.3 s** warm analysis) |
| Clean 1,476-action build with 20,835-symlink `ring` runfiles tree (`--disk_cache=`) | **21.5–26.6 s** (`CP 4.2–5.5 s`) | **39.1–55.6 s** (`CP 22.1–26.6 s`, `13.5 s` in 20k symlinks) |
| Live multi-worktree fleet (4–9 concurrent worktrees, 158k–799k staged files) | Full APFS copies per worktree | **99.8–100% network avoided** (`61–328 GiB`), **0 errors**, `0.01 ms` p50 lookup |
| AppleDouble `._*` sidecar files | 0 | **0** |

**Why the disk footprint drops by orders of magnitude (no compression):** blobs in `~/.bazel/cas/blobs/` are stored raw/uncompressed so `pread()` stays zero-copy through macOS's unified buffer cache. The reduction is purely **(1) lazy hydration**—remote outputs that no local process ever reads stay as ~1 KB metadata pointers in RAM (0 bytes on disk)—multiplied by **(2) cross-worktree SHA-256 deduplication** across all ~17 worktrees. *(Note: the 57 GB APFS baseline was accumulated across weeks of building many targets; `~/.bazel/cas/blobs/` starts at ~65–284 MB and grows only as unique blobs are actually read.)*

### Honest trade-offs & what's still missing

- **Cold clean builds are slower than APFS** for two measured FSKit V3 physics reasons:
  1. **Massive runfiles symlink trees inside `bazel-out/`**: FSKit V3 incurs ~`360 µs`/op kernel↔XPC round-trip on single-threaded `symlink()` calls (vs ~`75 µs` in-kernel APFS). In `sc-rs`, `crates__ring/_bs_.runfiles` creates **20,835 symlinks** (zig toolchain), accounting for **~13.5 s** on FSKit vs **1.6 s** on APFS (`--nobuild_runfile_links` avoids materializing unused runfiles trees).
  2. **XNU negative-dentry busting**: FSKit V3 does not yet expose a kernel directory-entry invalidation API for out-of-band gRPC mutations, so the host proxy busts XNU negative dentries with a 1-syscall `mkdir` (dirs) or `open(O_CREAT|O_EXCL)` (files) on paths Bazel probed as `ENOENT` before `StageArtifacts`. On normal builds without 20k-symlink runfiles trees (`542` actions), this adds ~`2.8 s` to the critical path while avoiding **100%** of remote-cache downloads.
- **Requires a remote cache or RBE endpoint.** Bazel rejects `--experimental_remote_output_service` if both `--remote_cache` and `--remote_executor` are empty—repos without a remote cache (or `--config=offline`) must pass `--config=apfs` (or clear the flag in their repo `.bazelrc`).
- **Single remote-cache config per mount (`~/.bazel/cas/config.json`).** Works out of the box with any REv2 `ByteStream/Read` server—**BuildBuddy**, **NativeLink**, **Buildbarn**, **EngFlow**, `bazel-remote`—including custom auth headers and mTLS (`tls_client_cert`/`tls_client_key`). If a single machine switches between multiple *different* remote caches (e.g., BuildBuddy Cloud + a separate LAN mTLS RBE cluster), per-endpoint dynamic routing isn't implemented yet; opt those configs out via `--experimental_remote_output_service=`.
- **Automatic CAS disk LRU GC cap (default 10 GiB, configurable via `BAZELFS_CAS_MAX_BYTES`)**: `~/.bazel/cas/blobs/` automatically evicts the coldest blobs down to 85% hysteresis while keeping recently read blobs hot; re-reading an evicted blob seamlessly re-fetches and SHA-256-verifies from the remote cache.
- **Fast incremental builds (`InitialOutputPathContents`)**: if no external process mutates `bazel-out/` between `FinalizeBuild` and the next `StartBuild`, `bazel.fskit.app` reports the prior clean `build_id` so Bazel skips scanning unchanged outputs.
- **No hardlinks (`ENOTSUP`)** and **ephemeral mount views**: unmounting/rebooting drops in-memory view trees cleanly (`ESTALE`), while `~/.bazel/cas/blobs/` persists on disk.

### Memory & disk behavior (APFS vs `bazel.fskit.app`)
- **Immutable/remote outputs** live in `~/.bazel/cas/blobs/` on APFS, deduplicated by SHA-256 across all worktrees and read through macOS's unified buffer cache (UBC)—zero duplicate RAM.
- **Local writes (dirty files)** stay in RAM only while small (`<= 256 KiB` per file) AND within a global **256 MiB** in-RAM dirty budget (`MAX_TOTAL_DIRTY_MEM`). Larger files—or anything beyond the 256 MiB cap—spill automatically to private APFS files under `~/.bazel/cas/dirty/`, which are unlinked immediately on deletion/drop.
- **Per-inode metadata** stays in RAM (~1–2 KB per live inode; ~50k inodes is ~50–100 MB) and is subject to normal macOS virtual memory paging under pressure.

---

## Worktree & Workflow Advantages

### With RBE (`--config=remote-exec` / `--config=cross-rbe`)
- Remote actions build on Linux/remote workers and stage pointers into `~/.bazel/mnt/<worktree_view>/` without transferring outputs to your laptop.
- Opening a binary in `lldb`, running `./bazel-bin/...`, or executing a local macOS test hydrates only the exact files read—once—for all worktrees.
- Running merge queues, agent worktrees (`wt-slot-1..12`), and interactive dev side-by-side no longer multiplies network egress or SSD wear by the number of worktrees.

### Without RBE (local builds + remote cache)
- Even when compiling locally with `darwin-sandbox`, remote cache hits from CI or another worktree stage instantaneously without downloading untouched `.rlib`s/artifacts.
- Once one worktree fetches a shared toolchain/dependency blob from the remote cache, every other worktree reads it straight from `~/.bazel/cas/blobs/` at local NVMe + kernel UBC page-cache speed (0 network traffic).
- Small newly written files (`<= 256 KiB`) stay in RAM without touching APFS until they spill >256 KiB or get hashed.

### Other advantages
- **Zero-read SHA-256 digests (`devfs.sha256` xattr)**: with `startup --unix_digest_hash_attribute_name=devfs.sha256`, Bazel reads the 32-byte digest directly from FSKit in ~10 µs without reading or hashing the file.
- **Seamless migration**: existing worktrees with APFS `bazel-out/` directories switch over automatically on the next `bazel build`—no `bazel clean` required.
- **Single-flag opt-out**: pass `--config=apfs` for any build where you want plain APFS `bazel-out/`.

---

## How to Use

### Requirements
- macOS 27.0+ (Apple Silicon) and Xcode 27+ (FSKit V3 SDK)
- Rust toolchain (`cargo`), `xcodegen`
- Bazel 9.3+ with an REv2 remote cache (BuildBuddy, NativeLink, Buildbarn, EngFlow, etc.)

### 1. Build, sign, and install

```bash
# 1-command test, build, sign, and in-place install (auto-detects your Apple Team ID, or pass DEVELOPMENT_TEAM=<ID>):
./scripts/deploy.sh
```

### 2. Enable the FSKit extension (once)

Open **System Settings → General → Login Items & Extensions → By Category → File System Extensions → `(i)`** and toggle **`bazel.fskit.app`** ON.

*(Use **By Category**, not **By App**—macOS's By App sheet currently fails to enable third-party FSKit modules with `EPERM`.)*

### 3. Configure CAS, mount path & remote cache

Create `~/.bazel/cas/config.json` (mode `0600`; see [examples/config.json.example](examples/config.json.example)):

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

Every path and port can also be overridden via CLI flags (`--mount`, `--cas`, `--port`, `--metrics-port`) or environment variables (`BAZELFS_MNT`, `BAZELFS_CAS`, `BAZELFS_PORT`, `BAZELFS_METRICS_PORT`). Run `bazel.fskit --config` to verify the resolved values.

### 4. Start the host service (or install as a LaunchAgent)

```bash
# Foreground: mounts ~/.bazel/mnt, runs ROS proxy on :8980 -> :8981, metrics on :9108
/Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --serve
```

To keep it running across logins, copy [examples/app.fskit.bazel.plist.example](examples/app.fskit.bazel.plist.example) to `~/Library/LaunchAgents/app.fskit.bazel.plist` and load it with `launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/app.fskit.bazel.plist`.

### 5. Enable machine-wide by default (`~/.bazelrc`)

Putting the flags in `~/.bazelrc` turns `bazel.fskit.app` on automatically for every Bazel 9+ repo and git worktree on your Mac:

```bazelrc
startup --unix_digest_hash_attribute_name=devfs.sha256
build --experimental_remote_output_service=grpc://127.0.0.1:8980
build --experimental_remote_output_service_output_path_prefix=/Users/<you>/.bazel/mnt

# Opt-outs (for offline builds, repos without a remote cache, or alternate RBE endpoints)
build:offline --experimental_remote_output_service=
build:apfs --experimental_remote_output_service=
```

*(Note: if you also work in Bazel repos that do **not** configure `--remote_cache` or `--remote_executor`, pass `--config=apfs` or add `build --experimental_remote_output_service=` to that repo's `.bazelrc`.)*

Verify it is active on any build:
```bash
readlink -f bazel-out
# -> /Users/<you>/.bazel/mnt/<output_base_id>_<epoch>_1
```

---

## Observability (SRE Golden 4 Signals)

Built-in lock-free telemetry (`src/metrics.rs`) covering **Latency**, **Traffic & Savings**, **Errors**, and **Saturation & Memory** across VFS ops, Bazel ROS RPCs, remote CAS ByteStream fetches, dirty RAM spills, and XNU negative-dentry invalidations:

- **macOS menu-bar status item** (runs automatically under `--serve`; zero background polling—refreshes on click; disable with `BAZELFS_NO_MENUBAR=1`): shows live `Network avoided %`, CAS disk/hit rate, active worktree views, error count, plus 1-click **Open Mount Folder**, **Open Prometheus Metrics**, **Copy `~/.bazelrc` Snippet**, and **Check for Updates…**.
- **Terminal dashboard** (best way to check in days later):
  ```bash
  /Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --status
  ```
  Key numbers to check: `Network avoided %` (`staged_bytes` vs `net_fetched`), `CAS local hit %`, `builds ok / failed`, `VFS/ROS/CAS/SHA-256 errors` (with last error string if non-zero), `Dirty RAM buffer` + `spills`, and live `Process RSS` of `BazelFSExtension` and `bazel.fskit`.
- **Prometheus scrape endpoint** (`0.0.4` histograms, counters, gauges):
  ```bash
  curl http://127.0.0.1:9108/metrics
  # or: /Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --metrics
  ```
- **Health check** (`200 ok` when host proxy + FSKit extension are both reachable, `503` otherwise):
  ```bash
  curl http://127.0.0.1:9108/healthz
  ```

---

## Architecture & TCB

```text
Bazel 9.3+ (--experimental_remote_output_service=grpc://127.0.0.1:8980)
        │
        ▼
bazel.fskit.app --serve (unsandboxed host: :8980 ROS proxy, :9108 Prometheus)
        │  gRPC (:8981) + exact O_CREAT|O_EXCL negative-dentry invalidation
        ▼
BazelFSExtension.appex (sandboxed FSKit V3 module mounted at ~/.bazel/mnt)
  ├─ Swift FSKit V3 adapter (fskit/DevFSVolume.swift)
  │    Handler + ReadWriteHandler + DataCacheHandler (.readCache/.writeBack)
  │    XattrHandler (devfs.sha256, zero AppleDouble) + concurrent remoteReadQueue
  ├─ Rust TCB (src/tcb/, #![forbid(unsafe_code)], std + sha2 only)
  │    ├─ core.rs : Immutable(BlobId) | Dirty(Mem <=256 KiB | APFS spill)
  │    └─ cas.rs  : SHA-256 + size verified immutable store (~/.bazel/cas/blobs)
  └─ Out-of-TCB ROS + Fetcher (src/ros/)
       ├─ BazelOutputService (FileArtifactLocator + TreeArtifactLocator)
       └─ TLS REv2 ByteStream.Read client (untrusted; every blob verified by cas.rs)
```

See [SPEC.md](SPEC.md) for the locked specification, [REVIEW_PACK.md](REVIEW_PACK.md) for the ~10-minute TCB code review guide, [examples/](examples/) for ready-to-use configs, and [CONTRIBUTING.md](CONTRIBUTING.md) if you want to contribute.

---

## Updates & Signed Releases (Sparkle 2)

`bazel.fskit.app` embeds **Sparkle 2** with EdDSA signature verification (`SUPublicEDKey`) and checks GitHub Releases automatically every 24h (set `BAZELFS_NO_AUTO_UPDATE=1` to disable):

- **Appcast feed**: `https://github.com/stefanpenner/bazel.fskit.app/releases/latest/download/appcast.xml`
- **Check manually**:
  ```bash
  /Applications/bazel.fskit.app/Contents/MacOS/bazel.fskit --check-updates
  ```
- **Cut a signed, notarized release** (Developer ID Application + `notarytool` + Sparkle `generate_appcast` → GitHub Releases):
  ```bash
  # One-time Apple notarization keychain profile:
  xcrun notarytool store-credentials bazel-fskit-notary \
    --apple-id <EMAIL> --team-id <TEAM_ID> --password <APP_SPECIFIC_PASSWORD>

  # Build, sign, notarize, generate EdDSA-signed appcast.xml, and publish:
  ./scripts/release.sh            # or --dry-run to inspect dist/updates/ locally
  ```

Sparkle replaces `/Applications/bazel.fskit.app` in place (same Bundle ID + Developer ID Team ID), preserving macOS File System Extensions approval, and `launchd` (`KeepAlive=true`) cleanly restarts `--serve`.

## License

MIT
