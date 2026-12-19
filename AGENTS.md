# AGENTS.md — devfs (`bazel.fskit.app`) Guardrails

1. **NEVER run `rm -rf /Applications/bazel.fskit.app`.**
   - Deleting the installed bundle unregisters `app.fskit.bazel.extension` from LaunchServices/`fskitd` and wipes the user's macOS File System Extensions approval, forcing a manual System Settings toggle.
   - Always update `/Applications/bazel.fskit.app` **in place** using `./scripts/deploy.sh` (`rsync -a --delete` after verifying `codesign --verify --deep --strict` and matching `TeamIdentifier` + `CFBundleIdentifier`).
2. **NEVER run ad-hoc concurrent `xcodebuild` / installs.**
   - Always deploy through `./scripts/deploy.sh`, which holds `/tmp/devfs-deploy.lock` so concurrent sessions cannot race builds or overwrite `/Applications/bazel.fskit.app`.
3. **Always remove the staged DerivedData `.app` copy after in-place install** (`./scripts/deploy.sh` does this automatically) so LaunchServices/`fskitd` registers only `/Applications/bazel.fskit.app`.
4. **Always run `cargo test --release` and `cargo test --release --manifest-path ffi/Cargo.toml` before deploying.**
5. **Gate performance & live correctness changes with `./scripts/bench.sh --gate --no-record`** (and record committed milestones with `./scripts/bench.sh --gate`), enforcing [`benchmarks/budgets.json`](benchmarks/budgets.json) and tracking per-commit history in [`benchmarks/HISTORY.md`](benchmarks/HISTORY.md).
