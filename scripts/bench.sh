#!/usr/bin/env bash
set -euo pipefail

# Runs the live bazelfs (FSKit V3) vs APFS sc-rs-tree benchmark and FSKitHashFix
# 600k-churn verifier, appends a per-commit record to benchmarks/history.jsonl,
# regenerates benchmarks/HISTORY.md, and prints deltas vs the prior commit.
#
# Usage:
#   ./scripts/bench.sh              # Run benchmarks, append to benchmarks/history.jsonl, update HISTORY.md
#   ./scripts/bench.sh --no-record  # Run benchmarks & print comparison without modifying tracked history
#   ./scripts/bench.sh --gate       # Also run live correctness verifier and fail non-zero on regression vs budgets.json

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RECORD=1
GATE=0
for arg in "$@"; do
  case "$arg" in
    --no-record) RECORD=0 ;;
    --gate) GATE=1 ;;
    -h|--help)
      sed -n '4,12p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$arg'" >&2
      exit 1
      ;;
  esac
done

cd "$REPO_ROOT"

if ! mount | grep -q "bazelfs" || ! curl -fsS http://127.0.0.1:9108/healthz >/dev/null 2>&1; then
  echo "ERROR: bazel.fskit.app is not mounted/healthy on 127.0.0.1:9108. Start it first." >&2
  exit 1
fi

TMP_DIR="$(mktemp -d /tmp/devfs_bench.XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT
FS_JSON="$TMP_DIR/fs_bench.json"
TCB_JSON="$TMP_DIR/tcb_bench.json"
HASH_LOG="$TMP_DIR/hash_bench.log"

if [[ "$GATE" == "1" ]]; then
  echo "==> Running live FSKit correctness verifier (verifier_live_fskit)..."
  cargo test --release --test verifier_live_fskit -- --ignored --nocapture
  echo ""
fi

echo "==> Running offline Rust TCB microbench & scaling gate..."
BAZELFS_TCB_BENCH_JSON="$TCB_JSON" cargo test --release --test bench_tcb_gate -- --nocapture

echo ""
echo "==> Running live bazelfs vs APFS sc-rs-tree benchmark..."
BAZELFS_BENCH_JSON="$FS_JSON" cargo test --release --test bench_live_fskit_vs_apfs -- --ignored --nocapture

echo ""
echo "==> Running FSKitHashFix 200k-live x 600k-churn benchmark..."
"$REPO_ROOT/scripts/verify_fskit_hash.sh" 2>&1 | tee "$HASH_LOG"

mkdir -p "$REPO_ROOT/benchmarks"
HISTORY_JSONL="$REPO_ROOT/benchmarks/history.jsonl"
HISTORY_MD="$REPO_ROOT/benchmarks/HISTORY.md"
BUDGETS_JSON="$REPO_ROOT/benchmarks/budgets.json"

python3 - "$REPO_ROOT" "$FS_JSON" "$TCB_JSON" "$HASH_LOG" "$HISTORY_JSONL" "$HISTORY_MD" "$BUDGETS_JSON" "$RECORD" "$GATE" <<'PY'
import datetime
import json
import os
import re
import statistics
import subprocess
import sys

repo_root, fs_json_path, tcb_json_path, hash_log_path, history_jsonl, history_md, budgets_path, record_s, gate_s = sys.argv[1:]
record = record_s == "1"
gate = gate_s == "1"

def cmd(args):
    try:
        return subprocess.check_output(args, cwd=repo_root, stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        return ""

with open(fs_json_path) as f:
    fs_data = json.load(f)

with open(tcb_json_path) as f:
    tcb_data = json.load(f)

with open(hash_log_path) as f:
    hash_txt = f.read()

rounds = []
for m in re.finditer(r"round (\d+): 100k churn = ([0-9.]+) ms \| 1k lookups = ([0-9.]+) ms", hash_txt):
    rounds.append({
        "round": int(m.group(1)),
        "churn_100k_ms": float(m.group(2)),
        "lookup_1k_ms": float(m.group(3)),
    })

entry = {
    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "commit": cmd(["git", "rev-parse", "HEAD"]),
    "commit_short": cmd(["git", "rev-parse", "--short", "HEAD"]),
    "commit_subject": cmd(["git", "log", "-1", "--pretty=%s"]),
    "branch": cmd(["git", "rev-parse", "--abbrev-ref", "HEAD"]),
    "dirty": bool(cmd(["git", "status", "--porcelain"])),
    "env": {
        "macos_version": cmd(["sw_vers", "-productVersion"]),
        "macos_build": cmd(["sysctl", "-n", "kern.osversion"]),
        "cpu": cmd(["sysctl", "-n", "machdep.cpu.brand_string"]),
        "vnodes_num": int(cmd(["sysctl", "-n", "kern.num_vnodes"]) or 0),
        "vnodes_max": int(cmd(["sysctl", "-n", "kern.maxvnodes"]) or 0),
    },
    "fs": fs_data,
    "tcb": tcb_data,
    "fh_hash_churn": {
        "rounds": rounds,
        "max_100k_churn_ms": max((r["churn_100k_ms"] for r in rounds), default=None),
        "avg_lookup_us": round(sum(r["lookup_1k_ms"] for r in rounds) / len(rounds), 3) if rounds else None,
    },
}

existing = []
if os.path.exists(history_jsonl):
    with open(history_jsonl) as f:
        for line in f:
            line = line.strip()
            if line:
                existing.append(json.loads(line))

prev = existing[-1] if existing else None

gate_failures = []
if gate and os.path.exists(budgets_path):
    with open(budgets_path) as f:
        budgets = json.load(f)
    ceilings = budgets.get("absolute_ceilings", {})
    b = entry["fs"]["bazelfs"]
    a = entry["fs"]["apfs"]
    t = entry["tcb"]
    fh = entry["fh_hash_churn"]

    observed_abs = {
        "stage_artifacts_ms": entry["fs"]["stage_artifacts_ms"],
        "ls15_warm_ms": b["ls15_warm_ms"],
        "ls500_warm_ms": b["ls500_warm_ms"],
        "find_warm_ms": b["find_warm_ms"],
        "lstat_1k_warm_us": b["lstat_1k_warm_us"],
        "readdir_500_us": b["readdir_500_us"],
        "unlink_us": b["unlink_us"],
        "rmdir_us": b["rmdir_us"],
        "digest_1m_xattr_us": b.get("digest_1m_xattr_us"),
        "fh_hash_max_100k_churn_ms": fh.get("max_100k_churn_ms"),
        "tcb_stage_10k_ms": t["stage_10k_ms"],
        "tcb_lookup_pub_us": t["lookup_pub_us"],
        "tcb_readdir_500_us": t["readdir_500_us"],
        "tcb_read_1m_into_us": t["read_1m_into_us"],
        "tcb_mut_cycle_us": t["mut_cycle_us"],
    }
    for key, limit in ceilings.items():
        val = observed_abs.get(key)
        if val is not None and val > limit:
            gate_failures.append(f"ABSOLUTE CEILING: {key} = {val:.2f} > limit {limit:.2f}")

    # Relative regression check vs rolling median of recent clean history runs.
    # For FSKit vs APFS ops, require BOTH raw regression AND APFS-normalized ratio regression
    # so temporary host CPU load never triggers false-positive gate failures.
    win = int(budgets.get("history_window", 5))
    max_raw = float(budgets.get("max_raw_regression_pct", 35.0))
    max_ratio = float(budgets.get("max_ratio_vs_apfs_regression_pct", 25.0))
    hist_clean = [e for e in existing if not e.get("dirty")][-win:]
    if hist_clean:
        def check_paired(label, cur_b, cur_a, get_b, get_a):
            hb = [get_b(e) for e in hist_clean if get_b(e) is not None]
            ha = [get_a(e) for e in hist_clean if get_a(e) is not None]
            if not hb or not ha or not cur_a:
                return
            med_b = statistics.median(hb)
            med_ratio = statistics.median([x / max(y, 1e-6) for x, y in zip(hb, ha)])
            raw_pct = (cur_b - med_b) / max(med_b, 1e-6) * 100.0
            cur_ratio = cur_b / max(cur_a, 1e-6)
            ratio_pct = (cur_ratio - med_ratio) / max(med_ratio, 1e-6) * 100.0
            if raw_pct > max_raw and ratio_pct > max_ratio:
                gate_failures.append(
                    f"REGRESSION: {label} = {cur_b:.2f} (+{raw_pct:.1f}% raw vs med {med_b:.2f}, "
                    f"ratio vs APFS {cur_ratio:.2f}x vs med {med_ratio:.2f}x = +{ratio_pct:.1f}%)"
                )

        check_paired("ls15_warm_ms", b["ls15_warm_ms"], a["ls15_warm_ms"], lambda e: e["fs"]["bazelfs"]["ls15_warm_ms"], lambda e: e["fs"]["apfs"]["ls15_warm_ms"])
        check_paired("find_warm_ms", b["find_warm_ms"], a["find_warm_ms"], lambda e: e["fs"]["bazelfs"]["find_warm_ms"], lambda e: e["fs"]["apfs"]["find_warm_ms"])
        check_paired("readdir_500_us", b["readdir_500_us"], a["readdir_500_us"], lambda e: e["fs"]["bazelfs"]["readdir_500_us"], lambda e: e["fs"]["apfs"]["readdir_500_us"])
        check_paired("unlink_us", b["unlink_us"], a["unlink_us"], lambda e: e["fs"]["bazelfs"]["unlink_us"], lambda e: e["fs"]["apfs"]["unlink_us"])
        check_paired("rmdir_us", b["rmdir_us"], a["rmdir_us"], lambda e: e["fs"]["bazelfs"]["rmdir_us"], lambda e: e["fs"]["apfs"]["rmdir_us"])

        stage_hist = [e["fs"]["stage_artifacts_ms"] for e in hist_clean]
        med_stage = statistics.median(stage_hist)
        stage_pct = (entry["fs"]["stage_artifacts_ms"] - med_stage) / max(med_stage, 1e-6) * 100.0
        if stage_pct > max_raw:
            gate_failures.append(
                f"REGRESSION: stage_artifacts_ms = {entry['fs']['stage_artifacts_ms']:.2f} ms (+{stage_pct:.1f}% vs med {med_stage:.2f} ms)"
            )

if record and not gate_failures:
    with open(history_jsonl, "a") as f:
        f.write(json.dumps(entry, separators=(",", ":")) + "\n")
    existing.append(entry)

def fmt_delta(cur, old, lower_is_better=True):
    if cur is None or old is None or old == 0:
        return ""
    pct = (cur - old) / old * 100.0
    if abs(pct) < 1.0:
        return " (≈)"
    sign = "+" if pct > 0 else ""
    good = (pct < 0) if lower_is_better else (pct > 0)
    tag = "faster" if good else "slower"
    return f" ({sign}{pct:.1f}% {tag})"

print("\n=== Per-Commit Summary ===")
b = entry["fs"]["bazelfs"]
a = entry["fs"]["apfs"]
pb = prev["fs"]["bazelfs"] if prev else None
print(f"Commit : {entry['commit_short']} ({entry['commit_subject']}){' [dirty]' if entry['dirty'] else ''}")
print(f"System : macOS {entry['env']['macos_version']} ({entry['env']['macos_build']}) | {entry['env']['cpu']} | vnodes={entry['env']['vnodes_num']}/{entry['env']['vnodes_max']}")
print(f"  /bin/ls top15 (warm)   : {b['ls15_warm_ms']:.2f} ms (APFS {a['ls15_warm_ms']:.2f} ms){fmt_delta(b['ls15_warm_ms'], pb['ls15_warm_ms'] if pb else None)}")
print(f"  find 10.6k (warm)      : {b['find_warm_ms']:.2f} ms (APFS {a['find_warm_ms']:.2f} ms){fmt_delta(b['find_warm_ms'], pb['find_warm_ms'] if pb else None)}")
print(f"  lstat 1k warm / cold   : {b['lstat_1k_warm_us']:.2f} / {b['lstat_1k_cold_us']:.1f} us (APFS {a['lstat_1k_warm_us']:.2f} / {a['lstat_1k_cold_us']:.1f} us)")
print(f"  rmdir (200x)           : {b['rmdir_us']:.1f} us (APFS {a['rmdir_us']:.1f} us){fmt_delta(b['rmdir_us'], pb['rmdir_us'] if pb else None)}")
print(f"  StageArtifacts 10.5k   : {entry['fs']['stage_artifacts_ms']:.2f} ms (APFS write {entry['fs']['apfs_materialize_ms']:.2f} ms)")
if b.get("digest_1m_xattr_us") is not None:
    print(f"  1 MiB digest (xattr)   : {b['digest_1m_xattr_us']:.1f} us (APFS sha256 {a['digest_1m_sha256_us']:.1f} us)")
if entry["fh_hash_churn"]["max_100k_churn_ms"] is not None:
    print(f"  FSFileHandle 600k churn: max {entry['fh_hash_churn']['max_100k_churn_ms']:.1f} ms/100k | {entry['fh_hash_churn']['avg_lookup_us']:.3f} us/lookup")
t = entry["tcb"]
print(f"  TCB offline microbench : stage10k={t['stage_10k_ms']:.2f} ms ({t['stage_scale_ratio']:.2f}x/5x) | lookup={t['lookup_pub_us']:.2f} us | readdir500={t['readdir_500_us']:.1f} us | read1M={t['read_1m_into_us']:.1f} us")

if gate:
    if gate_failures:
        print("\nBENCHMARK GATE FAILED:", file=sys.stderr)
        for msg in gate_failures:
            print(f"  - {msg}", file=sys.stderr)
        sys.exit(1)
    print("\nBENCHMARK GATE: PASS (all absolute ceilings and APFS-normalized regression budgets satisfied)")

if record:
    lines = [
        "# `bazel.fskit.app` Per-Commit Benchmark History",
        "",
        "Generated automatically by `./scripts/bench.sh` from [`benchmarks/history.jsonl`](history.jsonl).",
        "Regression budgets enforced by `./scripts/bench.sh --gate` live in [`benchmarks/budgets.json`](budgets.json).",
        "Each row runs an identical `sc-rs`-shaped tree (15 top config dirs, 100 crate dirs × 100 `.rlib`s = 10,000 files, 500-file flat dir, 1 MiB binary) on both live `bazelfs` (FSKit V3) and native APFS, plus offline Rust TCB microbenchmarks and the 200k-live × 600k-churn `FSFileHandle` dictionary stress test.",
        "",
        "## `bazelfs` (FSKit V3) Trend by Commit",
        "",
        "| Date (UTC) | Commit | macOS | vnodes | `/bin/ls` 15 (warm) | `eza -la` 15 | `find` 10.6k (warm) | `lstat` 1k warm / cold | `readdir` 500 | `rmdir` | `StageArtifacts` 10.5k | TCB `stage` 10k | `devfs.sha256` 1 MiB | `FSFileHandle` max 100k churn |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for e in existing:
        eb = e["fs"]["bazelfs"]
        env = e["env"]
        date = e["timestamp_utc"][:10]
        sha = f"`{e['commit_short']}`{'*' if e.get('dirty') else ''}"
        v_pct = (env["vnodes_num"] / env["vnodes_max"] * 100.0) if env.get("vnodes_max") else 0.0
        eza15 = f"{eb['eza15_warm_ms']:.1f} ms" if eb.get("eza15_warm_ms") is not None else "—"
        xattr = f"{eb['digest_1m_xattr_us']:.1f} µs" if eb.get("digest_1m_xattr_us") is not None else "—"
        churn = f"{e['fh_hash_churn']['max_100k_churn_ms']:.1f} ms" if e["fh_hash_churn"].get("max_100k_churn_ms") is not None else "—"
        tcb_s10k = f"{e['tcb']['stage_10k_ms']:.1f} ms" if e.get("tcb") and e["tcb"].get("stage_10k_ms") is not None else "—"
        lines.append(
            f"| {date} | {sha} | {env['macos_build']} | {v_pct:.0f}% | "
            f"{eb['ls15_warm_ms']:.2f} ms | {eza15} | {eb['find_warm_ms']:.1f} ms | "
            f"{eb['lstat_1k_warm_us']:.2f} / {eb['lstat_1k_cold_us']:.0f} µs | "
            f"{eb['readdir_500_us']:.0f} µs | {eb['rmdir_us']:.0f} µs | "
            f"{e['fs']['stage_artifacts_ms']:.1f} ms | {tcb_s10k} | {xattr} | {churn} |"
        )

    latest = existing[-1]
    lb = latest["fs"]["bazelfs"]
    la = latest["fs"]["apfs"]
    lines += [
        "",
        f"## Latest Commit (`{latest['commit_short']}`): `bazelfs` vs APFS",
        "",
        f"> {latest['commit_subject']} — macOS {latest['env']['macos_version']} ({latest['env']['macos_build']}), {latest['env']['cpu']}, `kern.num_vnodes = {latest['env']['vnodes_num']} / {latest['env']['vnodes_max']}`",
        "",
        "| Operation | `bazelfs` (FSKit V3) | APFS (native) | Ratio (`bazelfs / APFS`) |",
        "|---|---:|---:|---:|",
        f"| `/bin/ls` top 15 (cold / warm) | {lb['ls15_cold_ms']:.2f} / {lb['ls15_warm_ms']:.2f} ms | {la['ls15_cold_ms']:.2f} / {la['ls15_warm_ms']:.2f} ms | {lb['ls15_warm_ms']/max(la['ls15_warm_ms'],1e-6):.2f}× |",
    ]
    if lb.get("eza15_warm_ms") is not None and la.get("eza15_warm_ms") is not None:
        lines.append(
            f"| `eza -la` top 15 (cold / warm) | {lb['eza15_cold_ms']:.2f} / {lb['eza15_warm_ms']:.2f} ms | {la['eza15_cold_ms']:.2f} / {la['eza15_warm_ms']:.2f} ms | {lb['eza15_warm_ms']/max(la['eza15_warm_ms'],1e-6):.2f}× |"
        )
    lines.append(
        f"| `/bin/ls` flat 500 (cold / warm) | {lb['ls500_cold_ms']:.2f} / {lb['ls500_warm_ms']:.2f} ms | {la['ls500_cold_ms']:.2f} / {la['ls500_warm_ms']:.2f} ms | {lb['ls500_warm_ms']/max(la['ls500_warm_ms'],1e-6):.2f}× |"
    )
    if lb.get("eza500_warm_ms") is not None and la.get("eza500_warm_ms") is not None:
        lines.append(
            f"| `eza -la` flat 500 (cold / warm) | {lb['eza500_cold_ms']:.2f} / {lb['eza500_warm_ms']:.2f} ms | {la['eza500_cold_ms']:.2f} / {la['eza500_warm_ms']:.2f} ms | {lb['eza500_warm_ms']/max(la['eza500_warm_ms'],1e-6):.2f}× |"
        )
    lines += [
        f"| `find` {lb['find_entries']} entries (cold / warm) | {lb['find_cold_ms']:.1f} / {lb['find_warm_ms']:.1f} ms | {la['find_cold_ms']:.1f} / {la['find_warm_ms']:.1f} ms | {lb['find_warm_ms']/max(la['find_warm_ms'],1e-6):.2f}× |",
        f"| `lstat` 1k warm | {lb['lstat_1k_warm_us']:.2f} µs | {la['lstat_1k_warm_us']:.2f} µs | {lb['lstat_1k_warm_us']/max(la['lstat_1k_warm_us'],1e-6):.2f}× |",
        f"| `lstat` 1k cold / 10k cold | {lb['lstat_1k_cold_us']:.1f} / {lb['lstat_10k_cold_us']:.1f} µs | {la['lstat_1k_cold_us']:.1f} / {la['lstat_10k_cold_us']:.1f} µs | {lb['lstat_1k_cold_us']/max(la['lstat_1k_cold_us'],1e-6):.1f}× |",
        f"| `readdir` 500-entry dir | {lb['readdir_500_us']:.1f} µs | {la['readdir_500_us']:.1f} µs | {lb['readdir_500_us']/max(la['readdir_500_us'],1e-6):.2f}× |",
        f"| `create + write(128 B)` | {lb['create_write_us']:.1f} µs | {la['create_write_us']:.1f} µs | {lb['create_write_us']/max(la['create_write_us'],1e-6):.2f}× |",
        f"| `mkdir` / `unlink` / `rmdir` | {lb['mkdir_us']:.1f} / {lb['unlink_us']:.1f} / {lb['rmdir_us']:.1f} µs | {la['mkdir_us']:.1f} / {la['unlink_us']:.1f} / {la['rmdir_us']:.1f} µs | {lb['rmdir_us']/max(la['rmdir_us'],1e-6):.2f}× (rmdir) |",
        f"| `read` 1 MiB (cold / warm) | {lb['read_1m_cold_ms']:.2f} / {lb['read_1m_warm_ms']:.2f} ms ({lb['read_1m_warm_mibs']:.0f} MiB/s) | {la['read_1m_cold_ms']:.2f} / {la['read_1m_warm_ms']:.2f} ms ({la['read_1m_warm_mibs']:.0f} MiB/s) | {lb['read_1m_warm_ms']/max(la['read_1m_warm_ms'],1e-6):.2f}× |",
        f"| Stage {latest['fs']['staged_count']} files vs APFS write | {latest['fs']['stage_artifacts_ms']:.1f} ms | {latest['fs']['apfs_materialize_ms']:.1f} ms | **{latest['fs']['apfs_materialize_ms']/max(latest['fs']['stage_artifacts_ms'],1e-6):.1f}× faster** |",
    ]
    if lb.get("digest_1m_xattr_us") is not None:
        lines.append(
            f"| 1 MiB Bazel SHA-256 digest | {lb['digest_1m_xattr_us']:.1f} µs (`devfs.sha256` xattr) | {la['digest_1m_sha256_us']:.1f} µs (`read+sha256`) | **{la['digest_1m_sha256_us']/max(lb['digest_1m_xattr_us'],1e-6):.1f}× faster** |"
        )
    lines.append("")
    with open(history_md, "w") as f:
        f.write("\n".join(lines))
    print(f"\nRecorded to {history_jsonl} and updated {history_md} ({len(existing)} total run(s)).")
PY
