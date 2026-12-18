# Contributing to `bazel.fskit.app`

We follow **Compress → Break → Lock**: keep the Trusted Computing Base (TCB) small enough to audit in ~10 minutes, justify every mechanism with a concrete failure counterexample, and lock invariants with mechanical tests before shipping.

## Non-negotiable invariants

1. **Zero `unsafe` in `src/`.** `src/lib.rs` enforces `#![forbid(unsafe_code)]`. All C-ABI pointer handling stays quarantined in `ffi/src/lib.rs`, and every `pub unsafe extern "C" fn` must document a `# Safety` contract.
2. **Minimal TCB dependencies.** `src/tcb/` (`cas.rs`, `core.rs`, `neg.rs`) may depend **only** on `std` and `sha2`. Network clients, gRPC/protobuf, and HTTP metrics live outside `src/tcb/` and are treated as untrusted.
3. **FSKit V3+ only.** No loopback NFSv3, macFUSE, or kernel extensions.
4. **Never `rm -rf /Applications/bazel.fskit.app`.** Deleting the installed app bundle revokes macOS's File System Extensions approval. Always deploy in place via `./scripts/deploy.sh`.

## Local verification (required before opening a PR)

```bash
# Run all TCB, Bazel ROS, and C-ABI seam tests
cargo test --workspace --release

# Strict lint gate (zero warnings allowed)
cargo clippy --workspace --release --all-targets -- -D warnings

# Optional: run against a live mounted ~/.bazel/mnt + :8980 ROS proxy
cargo test --release --test verifier_live_fskit -- --ignored --nocapture
```

## Building & deploying locally on macOS 27+

```bash
# Uses your Apple signing identity (or pass DEVELOPMENT_TEAM=<YOUR_10_CHAR_TEAM_ID>)
./scripts/deploy.sh
```

See [SPEC.md](SPEC.md) for the locked design and [REVIEW_PACK.md](REVIEW_PACK.md) for the 10-minute TCB reading guide.
