//! SRE Golden 4 Signals (Latency, Traffic, Errors, Saturation) for `bazel.fskit.app`.
//!
//! 100% lock-free hot-path instrumentation (`AtomicU64` + fixed Prometheus histogram buckets)
//! exposed in standard Prometheus text exposition format (`0.0.4`) over HTTP (`/metrics`, `/healthz`).

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::tcb::cas::{BlobId, LocalCasPromoter, MAX_FILE_SIZE};
use crate::tcb::core::{FsCore, FsError};

/// Standard latency buckets in seconds (10 us -> 10 s), tuned for VFS, gRPC ROS, and remote CAS fetches.
pub const LATENCY_BUCKETS_SECS: &[f64] = &[
    0.000_01, // 10 us
    0.000_05, // 50 us
    0.000_1,  // 100 us
    0.000_25, // 250 us
    0.000_5,  // 500 us
    0.001,    // 1 ms
    0.002_5,  // 2.5 ms
    0.005,    // 5 ms
    0.01,     // 10 ms
    0.025,    // 25 ms
    0.05,     // 50 ms
    0.1,      // 100 ms
    0.25,     // 250 ms
    0.5,      // 500 ms
    1.0,      // 1 s
    2.5,      // 2.5 s
    5.0,      // 5 s
    10.0,     // 10 s
];

pub const VFS_OPS: &[&str] = &[
    "lookup", "getattr", "setattr", "create", "mkdir", "symlink",
    "readlink", "unlink", "rename", "read", "write", "readdir", "xattr", "rmdir",
];

pub const ROS_METHODS: &[&str] = &[
    "Clean", "StartBuild", "StageArtifacts", "FinalizeArtifacts", "FinalizeBuild", "BatchStat",
];

pub const REAPI_METHODS: &[&str] = &[
    "GetCapabilities",
    "FindMissingBlobs",
    "BatchUpdateBlobs",
    "BatchReadBlobs",
    "GetTree",
    "GetActionResult",
    "UpdateActionResult",
    "ByteStreamRead",
    "ByteStreamWrite",
    "QueryWriteStatus",
];

pub struct Histogram {
    /// Non-cumulative per-bucket counts (18 finite buckets + 1 `+Inf` overflow bucket).
    buckets: [AtomicU64; 19],
    count: AtomicU64,
    sum_nanos: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    pub fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_nanos: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn observe(&self, dur: Duration) {
        let secs = dur.as_secs_f64();
        let idx = LATENCY_BUCKETS_SECS
            .iter()
            .position(|&le| secs <= le)
            .unwrap_or(LATENCY_BUCKETS_SECS.len());
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_nanos
            .fetch_add(dur.as_nanos().min(u64::MAX as u128) as u64, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    pub fn write_prom(&self, out: &mut String, metric: &str, labels: &str) {
        let mut cum = 0u64;
        let comma = if labels.is_empty() { "" } else { "," };
        for (i, &le) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            cum += self.buckets[i].load(Ordering::Relaxed);
            let _ = writeln!(out, "{metric}_bucket{{{labels}{comma}le=\"{le}\"}} {cum}");
        }
        cum += self.buckets[LATENCY_BUCKETS_SECS.len()].load(Ordering::Relaxed);
        let _ = writeln!(out, "{metric}_bucket{{{labels}{comma}le=\"+Inf\"}} {cum}");
        let sum_s = self.sum_nanos.load(Ordering::Relaxed) as f64 / 1e9;
        let cnt = self.count.load(Ordering::Relaxed);
        if labels.is_empty() {
            let _ = writeln!(out, "{metric}_sum {sum_s:.6}");
            let _ = writeln!(out, "{metric}_count {cnt}");
        } else {
            let _ = writeln!(out, "{metric}_sum{{{labels}}} {sum_s:.6}");
            let _ = writeln!(out, "{metric}_count{{{labels}}} {cnt}");
        }
    }
}

/// Metrics collected inside the FSKit extension (`BazelFSExtension.appex`).
pub struct ExtensionMetrics {
    started_at: Instant,
    started_at_unix_secs: u64,
    binary_inode: u64,
    binary_mtime_unix_secs: u64,
    // 1. Latency
    vfs_latency: [Histogram; 14],
    pub cas_fetch_latency: Histogram,
    // 2. Traffic
    vfs_ops: [AtomicU64; 14],
    pub vfs_bytes_read: AtomicU64,
    pub vfs_bytes_written: AtomicU64,
    pub cas_reads_local: AtomicU64,
    pub cas_reads_remote: AtomicU64,
    pub cas_bytes_fetched: AtomicU64,
    pub xattr_digest_hits: AtomicU64,
    pub ros_staged_artifacts: AtomicU64,
    pub ros_staged_bytes: AtomicU64,
    // 3. Errors
    vfs_errors: [AtomicU64; 14],
    vfs_enoent: [AtomicU64; 14],
    pub vfs_expected_errnos: AtomicU64,
    pub cas_fetch_errors: AtomicU64,
    pub cas_integrity_mismatches: AtomicU64,
    pub cache_revoke_errors: AtomicU64,
    last_vfs_error: Mutex<String>,
    // 4. Saturation
    pub inflight_vfs_ops: AtomicI64,
    pub inflight_cas_fetches: AtomicI64,
}

impl Default for ExtensionMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ExtensionMetrics {
    fn current_exe_identity() -> (u64, u64) {
        let Ok(exe) = std::env::current_exe() else { return (0, 0); };
        let Ok(meta) = std::fs::metadata(exe) else { return (0, 0); };
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            meta.ino()
        };
        #[cfg(not(unix))]
        let inode = 0;
        let mtime = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        (inode, mtime)
    }

    pub fn new() -> Self {
        let started_at_unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let (binary_inode, binary_mtime_unix_secs) = Self::current_exe_identity();
        Self {
            started_at: Instant::now(),
            started_at_unix_secs,
            binary_inode,
            binary_mtime_unix_secs,
            vfs_latency: std::array::from_fn(|_| Histogram::new()),
            cas_fetch_latency: Histogram::new(),
            vfs_ops: std::array::from_fn(|_| AtomicU64::new(0)),
            vfs_bytes_read: AtomicU64::new(0),
            vfs_bytes_written: AtomicU64::new(0),
            cas_reads_local: AtomicU64::new(0),
            cas_reads_remote: AtomicU64::new(0),
            cas_bytes_fetched: AtomicU64::new(0),
            xattr_digest_hits: AtomicU64::new(0),
            ros_staged_artifacts: AtomicU64::new(0),
            ros_staged_bytes: AtomicU64::new(0),
            vfs_errors: std::array::from_fn(|_| AtomicU64::new(0)),
            vfs_enoent: std::array::from_fn(|_| AtomicU64::new(0)),
            vfs_expected_errnos: AtomicU64::new(0),
            cas_fetch_errors: AtomicU64::new(0),
            cas_integrity_mismatches: AtomicU64::new(0),
            cache_revoke_errors: AtomicU64::new(0),
            last_vfs_error: Mutex::new(String::new()),
            inflight_vfs_ops: AtomicI64::new(0),
            inflight_cas_fetches: AtomicI64::new(0),
        }
    }

    #[inline]
    pub fn begin_vfs(&self) -> Instant {
        self.inflight_vfs_ops.fetch_add(1, Ordering::Relaxed);
        Instant::now()
    }

    #[inline]
    pub fn end_vfs(&self, op_idx: usize, t0: Instant, errno: i32) {
        self.inflight_vfs_ops.fetch_sub(1, Ordering::Relaxed);
        if op_idx < self.vfs_ops.len() {
            self.vfs_ops[op_idx].fetch_add(1, Ordering::Relaxed);
            self.vfs_latency[op_idx].observe(t0.elapsed());
            if errno == 2 {
                // ENOENT (expected on negative lookups / Bazel probes)
                self.vfs_enoent[op_idx].fetch_add(1, Ordering::Relaxed);
            } else if errno == 17 || errno == 30 || errno == 66 || errno == 70 || errno == 93 {
                // Expected POSIX probes: EEXIST(17), EROFS(30 on mount-root Spotlight/Finder probes),
                // ENOTEMPTY(66 on Bazel rmdir probes), ESTALE(70 after Clean retires a view), ENOATTR(93)
                self.vfs_expected_errnos.fetch_add(1, Ordering::Relaxed);
            } else if errno != 0 {
                self.vfs_errors[op_idx].fetch_add(1, Ordering::Relaxed);
                *self.last_vfs_error.lock().unwrap() = format!("op={} errno={}", VFS_OPS[op_idx], errno);
            }
        }
    }

    pub fn render_prometheus(&self, core: &FsCore) -> String {
        let mut out = String::with_capacity(8192);
        let snap = core.telemetry_snapshot();

        // Uptime & binary identity (for upgrade-remount detection)
        let _ = writeln!(out, "# HELP bazelfs_extension_uptime_seconds FSKit extension process uptime in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_extension_uptime_seconds gauge");
        let _ = writeln!(out, "bazelfs_extension_uptime_seconds {:.3}", self.started_at.elapsed().as_secs_f64());

        let _ = writeln!(out, "# HELP bazelfs_extension_started_at_unix Unix timestamp (seconds) when the FSKit extension started.");
        let _ = writeln!(out, "# TYPE bazelfs_extension_started_at_unix gauge");
        let _ = writeln!(out, "bazelfs_extension_started_at_unix {}", self.started_at_unix_secs);

        if self.binary_inode > 0 {
            let _ = writeln!(out, "# HELP bazelfs_extension_binary_inode Inode number of the running FSKit extension binary at startup.");
            let _ = writeln!(out, "# TYPE bazelfs_extension_binary_inode gauge");
            let _ = writeln!(out, "bazelfs_extension_binary_inode {}", self.binary_inode);
        }
        if self.binary_mtime_unix_secs > 0 {
            let _ = writeln!(out, "# HELP bazelfs_extension_binary_mtime_unix Modification timestamp (seconds) of the running FSKit extension binary at startup.");
            let _ = writeln!(out, "# TYPE bazelfs_extension_binary_mtime_unix gauge");
            let _ = writeln!(out, "bazelfs_extension_binary_mtime_unix {}", self.binary_mtime_unix_secs);
        }

        // --- GOLDEN SIGNAL 1: LATENCY ---
        let _ = writeln!(out, "# HELP bazelfs_vfs_op_duration_seconds VFS operation latency in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_op_duration_seconds histogram");
        for (i, &op) in VFS_OPS.iter().enumerate() {
            if self.vfs_latency[i].count() > 0 {
                self.vfs_latency[i].write_prom(&mut out, "bazelfs_vfs_op_duration_seconds", &format!("op=\"{op}\""));
            }
        }
        let _ = writeln!(out, "# HELP bazelfs_cas_fetch_duration_seconds Remote CAS ByteStream fetch latency in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_fetch_duration_seconds histogram");
        self.cas_fetch_latency.write_prom(&mut out, "bazelfs_cas_fetch_duration_seconds", "");

        // --- GOLDEN SIGNAL 2: TRAFFIC ---
        let _ = writeln!(out, "# HELP bazelfs_vfs_ops_total Total VFS operations handled by FSKit volume.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_ops_total counter");
        for (i, &op) in VFS_OPS.iter().enumerate() {
            let v = self.vfs_ops[i].load(Ordering::Relaxed);
            if v > 0 {
                let _ = writeln!(out, "bazelfs_vfs_ops_total{{op=\"{op}\"}} {v}");
            }
        }
        let _ = writeln!(out, "# HELP bazelfs_vfs_bytes_total Total VFS payload bytes read or written.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_bytes_total counter");
        let _ = writeln!(out, "bazelfs_vfs_bytes_total{{direction=\"read\"}} {}", self.vfs_bytes_read.load(Ordering::Relaxed));
        let _ = writeln!(out, "bazelfs_vfs_bytes_total{{direction=\"write\"}} {}", self.vfs_bytes_written.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_cas_reads_total Local CAS hits vs cold remote ByteStream fetches.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_reads_total counter");
        let _ = writeln!(out, "bazelfs_cas_reads_total{{source=\"local\"}} {}", self.cas_reads_local.load(Ordering::Relaxed));
        let _ = writeln!(out, "bazelfs_cas_reads_total{{source=\"remote\"}} {}", self.cas_reads_remote.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_cas_bytes_fetched_total Network bytes fetched from remote CAS (BuildBuddy/REv2).");
        let _ = writeln!(out, "# TYPE bazelfs_cas_bytes_fetched_total counter");
        let _ = writeln!(out, "bazelfs_cas_bytes_fetched_total {}", self.cas_bytes_fetched.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_xattr_digest_hits_total Zero-read O(1) devfs.sha256 xattr digest hits.");
        let _ = writeln!(out, "# TYPE bazelfs_xattr_digest_hits_total counter");
        let _ = writeln!(out, "bazelfs_xattr_digest_hits_total {}", self.xattr_digest_hits.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_ros_staged_artifacts_total Total Bazel artifacts staged lazily via StageArtifacts.");
        let _ = writeln!(out, "# TYPE bazelfs_ros_staged_artifacts_total counter");
        let _ = writeln!(out, "bazelfs_ros_staged_artifacts_total {}", self.ros_staged_artifacts.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_ros_staged_bytes_total Total logical bytes of artifacts staged lazily (compare vs cas_bytes_fetched_total).");
        let _ = writeln!(out, "# TYPE bazelfs_ros_staged_bytes_total counter");
        let _ = writeln!(out, "bazelfs_ros_staged_bytes_total {}", self.ros_staged_bytes.load(Ordering::Relaxed));

        // --- GOLDEN SIGNAL 3: ERRORS ---
        let _ = writeln!(out, "# HELP bazelfs_vfs_errors_total Unexpected VFS errors by operation.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_errors_total counter");
        let mut total_vfs_err = 0u64;
        for (i, &op) in VFS_OPS.iter().enumerate() {
            let v = self.vfs_errors[i].load(Ordering::Relaxed);
            total_vfs_err += v;
            if v > 0 {
                let _ = writeln!(out, "bazelfs_vfs_errors_total{{op=\"{op}\"}} {v}");
            }
        }
        if total_vfs_err == 0 {
            let _ = writeln!(out, "bazelfs_vfs_errors_total{{op=\"all\"}} 0");
        }
        let last_err = self.last_vfs_error.lock().unwrap().clone();
        if !last_err.is_empty() {
            let _ = writeln!(out, "# LAST_VFS_ERROR: {last_err}");
        }
        let _ = writeln!(out, "# HELP bazelfs_vfs_enoent_total Expected ENOENT lookup probes.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_enoent_total counter");
        let _ = writeln!(out, "bazelfs_vfs_enoent_total {}", self.vfs_enoent[0].load(Ordering::Relaxed));
        let _ = writeln!(out, "# HELP bazelfs_vfs_expected_errnos_total Expected POSIX probe errnos (EEXIST/EROFS/ENOTEMPTY/ENOATTR).");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_expected_errnos_total counter");
        let _ = writeln!(out, "bazelfs_vfs_expected_errnos_total {}", self.vfs_expected_errnos.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_cas_fetch_errors_total Failed remote CAS ByteStream fetches.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_fetch_errors_total counter");
        let _ = writeln!(out, "bazelfs_cas_fetch_errors_total {}", self.cas_fetch_errors.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_cas_integrity_mismatches_total SHA-256 verification failures (must be 0).");
        let _ = writeln!(out, "# TYPE bazelfs_cas_integrity_mismatches_total counter");
        let _ = writeln!(out, "bazelfs_cas_integrity_mismatches_total {}", self.cas_integrity_mismatches.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_cache_revoke_errors_total Failed FSKit setCacheState(.revoke) calls on out-of-band replacement.");
        let _ = writeln!(out, "# TYPE bazelfs_cache_revoke_errors_total counter");
        let _ = writeln!(out, "bazelfs_cache_revoke_errors_total {}", self.cache_revoke_errors.load(Ordering::Relaxed));

        // --- GOLDEN SIGNAL 4: SATURATION ---
        let _ = writeln!(out, "# HELP bazelfs_inflight_vfs_ops Concurrent VFS operations currently executing.");
        let _ = writeln!(out, "# TYPE bazelfs_inflight_vfs_ops gauge");
        let _ = writeln!(out, "bazelfs_inflight_vfs_ops {}", self.inflight_vfs_ops.load(Ordering::Relaxed).max(0));

        let _ = writeln!(out, "# HELP bazelfs_inflight_cas_fetches Concurrent remote CAS fetches currently executing.");
        let _ = writeln!(out, "# TYPE bazelfs_inflight_cas_fetches gauge");
        let _ = writeln!(out, "bazelfs_inflight_cas_fetches {}", self.inflight_cas_fetches.load(Ordering::Relaxed).max(0));

        let _ = writeln!(out, "# HELP bazelfs_active_views Active Bazel worktree views mounted.");
        let _ = writeln!(out, "# TYPE bazelfs_active_views gauge");
        let _ = writeln!(out, "bazelfs_active_views {}", snap.active_views);

        let _ = writeln!(out, "# HELP bazelfs_inodes_total Live in-memory inodes across all active views.");
        let _ = writeln!(out, "# TYPE bazelfs_inodes_total gauge");
        let _ = writeln!(out, "bazelfs_inodes_total {}", snap.inodes_total);

        let _ = writeln!(out, "# HELP bazelfs_neg_entries_tracked Negative-lookup entries currently tracked (FIFO-evicting).");
        let _ = writeln!(out, "# TYPE bazelfs_neg_entries_tracked gauge");
        let _ = writeln!(out, "bazelfs_neg_entries_tracked {}", snap.neg_entries_tracked);

        let _ = writeln!(out, "# HELP bazelfs_neg_entries_cap Capacity of the FIFO negative-lookup tracker.");
        let _ = writeln!(out, "# TYPE bazelfs_neg_entries_cap gauge");
        let _ = writeln!(out, "bazelfs_neg_entries_cap {}", snap.neg_entries_cap);

        let _ = writeln!(out, "# HELP bazelfs_neg_entries_evicted_total Total oldest negative-lookup entries evicted by FIFO cap.");
        let _ = writeln!(out, "# TYPE bazelfs_neg_entries_evicted_total counter");
        let _ = writeln!(out, "bazelfs_neg_entries_evicted_total {}", snap.neg_entries_evicted);

        let _ = writeln!(out, "# HELP bazelfs_cas_verified_blobs Verified CAS blobs currently warm in memory.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_verified_blobs gauge");
        let _ = writeln!(out, "bazelfs_cas_verified_blobs {}", snap.cas_verified_blobs);

        let _ = writeln!(out, "# HELP bazelfs_cas_max_bytes Configured LRU disk cap for shared CAS blobs.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_max_bytes gauge");
        let _ = writeln!(out, "bazelfs_cas_max_bytes {}", snap.cas_max_disk_bytes);

        // Keep the original gauge for older hosts and dashboards.
        let _ = writeln!(out, "# HELP bazelfs_cas_max_disk_bytes Configured LRU disk cap for shared CAS blobs.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_max_disk_bytes gauge");
        let _ = writeln!(out, "bazelfs_cas_max_disk_bytes {}", snap.cas_max_disk_bytes);

        let _ = writeln!(out, "# HELP bazelfs_cas_evicted_blobs_total Total CAS blobs evicted by LRU GC.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_evicted_blobs_total counter");
        let _ = writeln!(out, "bazelfs_cas_evicted_blobs_total {}", snap.cas_evicted_blobs);

        let _ = writeln!(out, "# HELP bazelfs_cas_evicted_bytes_total Total CAS bytes freed by LRU GC.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_evicted_bytes_total counter");
        let _ = writeln!(out, "bazelfs_cas_evicted_bytes_total {}", snap.cas_evicted_bytes);

        let _ = writeln!(out, "# HELP bazelfs_cas_disk_cache_hits_total Local Bazel --disk_cache CAS blobs promoted via clonefile/copy before remote fetch.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_disk_cache_hits_total counter");
        let _ = writeln!(out, "bazelfs_cas_disk_cache_hits_total {}", snap.cas_disk_cache_hits);

        let _ = writeln!(out, "# HELP bazelfs_cas_disk_cache_bytes_total Bytes hydrated from local Bazel --disk_cache without WAN fetch.");
        let _ = writeln!(out, "# TYPE bazelfs_cas_disk_cache_bytes_total counter");
        let _ = writeln!(out, "bazelfs_cas_disk_cache_bytes_total {}", snap.cas_disk_cache_bytes);

        let _ = writeln!(out, "# HELP bazelfs_dirty_mem_bytes In-RAM small dirty file bytes currently held (auto-spills to APFS above cap).");
        let _ = writeln!(out, "# TYPE bazelfs_dirty_mem_bytes gauge");
        let _ = writeln!(out, "bazelfs_dirty_mem_bytes {}", snap.dirty_mem_bytes);

        let _ = writeln!(out, "# HELP bazelfs_dirty_mem_cap_bytes Global in-RAM dirty file budget in bytes.");
        let _ = writeln!(out, "# TYPE bazelfs_dirty_mem_cap_bytes gauge");
        let _ = writeln!(out, "bazelfs_dirty_mem_cap_bytes {}", snap.dirty_mem_cap_bytes);

        let _ = writeln!(out, "# HELP bazelfs_dirty_disk_files Active dirty files currently spilled to APFS backing files.");
        let _ = writeln!(out, "# TYPE bazelfs_dirty_disk_files gauge");
        let _ = writeln!(out, "bazelfs_dirty_disk_files {}", snap.dirty_disk_files);

        let _ = writeln!(out, "# HELP bazelfs_dirty_spills_total Total times an in-RAM dirty file spilled to APFS.");
        let _ = writeln!(out, "# TYPE bazelfs_dirty_spills_total counter");
        let _ = writeln!(out, "bazelfs_dirty_spills_total {}", snap.dirty_spills_total);

        out
    }
}

/// Metrics collected inside the unsandboxed host ROS proxy (`bazel.fskit.app --serve`).
pub struct ProxyMetrics {
    started_at: Instant,
    ros_latency: [Histogram; 6],
    pub neg_bust_latency: Histogram,
    ros_rpcs: [AtomicU64; 6],
    ros_errors: [AtomicU64; 6],
    pub ros_cancelled: AtomicU64,
    pub builds_succeeded: AtomicU64,
    pub builds_failed: AtomicU64,
    pub neg_bust_paths_total: AtomicU64,
    pub inflight_ros_rpcs: AtomicI64,
    pub inflight_neg_busts: AtomicI64,
    last_ros_error: Mutex<String>,
    // Experimental opt-in local REAPI v2 cache metrics (zero output when disabled).
    pub reapi_enabled: AtomicBool,
    reapi_rpcs: [AtomicU64; 10],
    pub reapi_ac_hits: AtomicU64,
    pub reapi_ac_misses: AtomicU64,
    pub reapi_bytes_in: AtomicU64,
    pub reapi_bytes_out: AtomicU64,
}

impl Default for ProxyMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ProxyMetrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            ros_latency: std::array::from_fn(|_| Histogram::new()),
            neg_bust_latency: Histogram::new(),
            ros_rpcs: std::array::from_fn(|_| AtomicU64::new(0)),
            ros_errors: std::array::from_fn(|_| AtomicU64::new(0)),
            ros_cancelled: AtomicU64::new(0),
            builds_succeeded: AtomicU64::new(0),
            builds_failed: AtomicU64::new(0),
            neg_bust_paths_total: AtomicU64::new(0),
            inflight_ros_rpcs: AtomicI64::new(0),
            inflight_neg_busts: AtomicI64::new(0),
            last_ros_error: Mutex::new(String::new()),
            reapi_enabled: AtomicBool::new(false),
            reapi_rpcs: std::array::from_fn(|_| AtomicU64::new(0)),
            reapi_ac_hits: AtomicU64::new(0),
            reapi_ac_misses: AtomicU64::new(0),
            reapi_bytes_in: AtomicU64::new(0),
            reapi_bytes_out: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn record_reapi_rpc(&self, method_idx: usize) {
        if method_idx < self.reapi_rpcs.len() {
            self.reapi_rpcs[method_idx].fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn start_rpc(self: &Arc<Self>, method_idx: usize) -> RpcGuard {
        self.inflight_ros_rpcs.fetch_add(1, Ordering::Relaxed);
        RpcGuard {
            metrics: Arc::clone(self),
            method_idx,
            t0: Instant::now(),
            cancelled: Arc::new(AtomicBool::new(false)),
            finished: false,
        }
    }

    #[inline]
    fn end_rpc(&self, method_idx: usize, t0: Instant, err: Option<&str>) {
        self.inflight_ros_rpcs.fetch_sub(1, Ordering::Relaxed);
        if method_idx < self.ros_rpcs.len() {
            self.ros_rpcs[method_idx].fetch_add(1, Ordering::Relaxed);
            self.ros_latency[method_idx].observe(t0.elapsed());
            if let Some(msg) = err {
                self.ros_errors[method_idx].fetch_add(1, Ordering::Relaxed);
                let clean = msg.replace('\n', " ");
                *self.last_ros_error.lock().unwrap() = format!("method={} {}", ROS_METHODS[method_idx], clean);
            }
        }
    }

    pub fn render_prometheus(&self, cas_dir: Option<&Path>) -> String {
        let mut out = String::with_capacity(4096);
        let _ = writeln!(out, "# HELP bazelfs_proxy_uptime_seconds Host ROS proxy uptime in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_proxy_uptime_seconds gauge");
        let _ = writeln!(out, "bazelfs_proxy_uptime_seconds {:.3}", self.started_at.elapsed().as_secs_f64());

        let _ = writeln!(out, "# HELP bazelfs_ros_rpc_duration_seconds Bazel Remote Output Service gRPC latency in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_ros_rpc_duration_seconds histogram");
        for (i, &m) in ROS_METHODS.iter().enumerate() {
            if self.ros_latency[i].count() > 0 {
                self.ros_latency[i].write_prom(&mut out, "bazelfs_ros_rpc_duration_seconds", &format!("method=\"{m}\""));
            }
        }

        let _ = writeln!(out, "# HELP bazelfs_vfs_neg_bust_duration_seconds XNU negative-dentry invalidation latency in seconds.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_neg_bust_duration_seconds histogram");
        self.neg_bust_latency.write_prom(&mut out, "bazelfs_vfs_neg_bust_duration_seconds", "");

        let _ = writeln!(out, "# HELP bazelfs_ros_rpcs_total Total Bazel ROS RPCs handled.");
        let _ = writeln!(out, "# TYPE bazelfs_ros_rpcs_total counter");
        for (i, &m) in ROS_METHODS.iter().enumerate() {
            let v = self.ros_rpcs[i].load(Ordering::Relaxed);
            if v > 0 {
                let _ = writeln!(out, "bazelfs_ros_rpcs_total{{method=\"{m}\"}} {v}");
            }
        }

        let _ = writeln!(out, "# HELP bazelfs_vfs_neg_bust_paths_total Total XNU negative dentries invalidated via O_CREAT|O_EXCL.");
        let _ = writeln!(out, "# TYPE bazelfs_vfs_neg_bust_paths_total counter");
        let _ = writeln!(out, "bazelfs_vfs_neg_bust_paths_total {}", self.neg_bust_paths_total.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_builds_total Total finalized Bazel builds by outcome.");
        let _ = writeln!(out, "# TYPE bazelfs_builds_total counter");
        let _ = writeln!(out, "bazelfs_builds_total{{outcome=\"success\"}} {}", self.builds_succeeded.load(Ordering::Relaxed));
        let _ = writeln!(out, "bazelfs_builds_total{{outcome=\"failed\"}} {}", self.builds_failed.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_ros_cancelled_total Total Bazel ROS RPCs cancelled mid-flight by client.");
        let _ = writeln!(out, "# TYPE bazelfs_ros_cancelled_total counter");
        let _ = writeln!(out, "bazelfs_ros_cancelled_total {}", self.ros_cancelled.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP bazelfs_ros_errors_total Total Bazel ROS RPC errors by method.");
        let _ = writeln!(out, "# TYPE bazelfs_ros_errors_total counter");
        let mut total_err = 0u64;
        for (i, &m) in ROS_METHODS.iter().enumerate() {
            let v = self.ros_errors[i].load(Ordering::Relaxed);
            total_err += v;
            if v > 0 {
                let _ = writeln!(out, "bazelfs_ros_errors_total{{method=\"{m}\"}} {v}");
            }
        }
        if total_err == 0 {
            let _ = writeln!(out, "bazelfs_ros_errors_total{{method=\"all\"}} 0");
        }
        let last_ros = self.last_ros_error.lock().unwrap().clone();
        if !last_ros.is_empty() {
            let _ = writeln!(out, "# LAST_ROS_ERROR: {last_ros}");
        }

        let _ = writeln!(out, "# HELP bazelfs_inflight_ros_rpcs Concurrent Bazel ROS RPCs currently executing.");
        let _ = writeln!(out, "# TYPE bazelfs_inflight_ros_rpcs gauge");
        let _ = writeln!(out, "bazelfs_inflight_ros_rpcs {}", self.inflight_ros_rpcs.load(Ordering::Relaxed).max(0));

        let _ = writeln!(out, "# HELP bazelfs_inflight_neg_busts Concurrent XNU negative-dentry invalidations executing.");
        let _ = writeln!(out, "# TYPE bazelfs_inflight_neg_busts gauge");
        let _ = writeln!(out, "bazelfs_inflight_neg_busts {}", self.inflight_neg_busts.load(Ordering::Relaxed).max(0));

        if self.reapi_enabled.load(Ordering::Relaxed) {
            let _ = writeln!(out, "# HELP bazelfs_local_reapi_enabled Whether experimental local REAPI v2 cache is enabled (1=on).");
            let _ = writeln!(out, "# TYPE bazelfs_local_reapi_enabled gauge");
            let _ = writeln!(out, "bazelfs_local_reapi_enabled 1");

            let _ = writeln!(out, "# HELP bazelfs_local_reapi_rpcs_total Total experimental local REAPI v2 RPCs handled.");
            let _ = writeln!(out, "# TYPE bazelfs_local_reapi_rpcs_total counter");
            for (i, &m) in REAPI_METHODS.iter().enumerate() {
                let v = self.reapi_rpcs[i].load(Ordering::Relaxed);
                if v > 0 {
                    let _ = writeln!(out, "bazelfs_local_reapi_rpcs_total{{method=\"{m}\"}} {v}");
                }
            }

            let _ = writeln!(out, "# HELP bazelfs_local_reapi_ac_total Total local REAPI v2 ActionCache lookups by outcome.");
            let _ = writeln!(out, "# TYPE bazelfs_local_reapi_ac_total counter");
            let _ = writeln!(out, "bazelfs_local_reapi_ac_total{{outcome=\"hit\"}} {}", self.reapi_ac_hits.load(Ordering::Relaxed));
            let _ = writeln!(out, "bazelfs_local_reapi_ac_total{{outcome=\"miss\"}} {}", self.reapi_ac_misses.load(Ordering::Relaxed));

            let _ = writeln!(out, "# HELP bazelfs_local_reapi_bytes_total Total bytes transferred through local REAPI v2 CAS.");
            let _ = writeln!(out, "# TYPE bazelfs_local_reapi_bytes_total counter");
            let _ = writeln!(out, "bazelfs_local_reapi_bytes_total{{direction=\"in\"}} {}", self.reapi_bytes_in.load(Ordering::Relaxed));
            let _ = writeln!(out, "bazelfs_local_reapi_bytes_total{{direction=\"out\"}} {}", self.reapi_bytes_out.load(Ordering::Relaxed));
        }

        if let Some(cas) = cas_dir {
            let (blobs, bytes) = scan_cas_disk(cas);
            let _ = writeln!(out, "# HELP bazelfs_cas_disk_blobs Total deduplicated blobs stored on disk in shared CAS.");
            let _ = writeln!(out, "# TYPE bazelfs_cas_disk_blobs gauge");
            let _ = writeln!(out, "bazelfs_cas_disk_blobs {blobs}");
            let _ = writeln!(out, "# HELP bazelfs_cas_disk_bytes Total physical bytes stored on disk in shared CAS.");
            let _ = writeln!(out, "# TYPE bazelfs_cas_disk_bytes gauge");
            let _ = writeln!(out, "bazelfs_cas_disk_bytes {bytes}");
        }
        out
    }
}

/// RAII guard for in-flight ROS RPC metrics; guarantees `inflight_ros_rpcs` never leaks on cancellation.
pub struct RpcGuard {
    metrics: Arc<ProxyMetrics>,
    method_idx: usize,
    t0: Instant,
    cancelled: Arc<AtomicBool>,
    finished: bool,
}

impl RpcGuard {
    pub fn cancelled_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }

    pub fn finish(mut self, err: Option<&str>) {
        self.finished = true;
        self.metrics.end_rpc(self.method_idx, self.t0, err);
    }
}

impl Drop for RpcGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.cancelled.store(true, Ordering::Relaxed);
            self.metrics.inflight_ros_rpcs.fetch_sub(1, Ordering::Relaxed);
            self.metrics.ros_cancelled.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn scan_cas_disk(cas_root: &Path) -> (u64, u64) {
    let blobs_dir = cas_root.join("blobs");
    let Ok(shards) = std::fs::read_dir(&blobs_dir) else {
        return (0, 0);
    };
    let mut count = 0u64;
    let mut bytes = 0u64;
    for shard in shards.flatten() {
        if let Ok(entries) = std::fs::read_dir(shard.path()) {
            for e in entries.flatten() {
                if let Ok(meta) = e.metadata()
                    && meta.is_file()
                {
                    count += 1;
                    bytes += meta.len();
                }
            }
        }
    }
    (count, bytes)
}

/// Spawns a tiny non-blocking HTTP/1.1 Prometheus server on `127.0.0.1:<port>` serving `/metrics` and `/healthz`.
pub fn spawn_http_metrics_server<F>(port: u16, render: F) -> std::io::Result<SocketAddr>
where
    F: Fn(&str, &str) -> HttpReply + Send + Sync + 'static,
{
    let listener = TcpListener::bind(("127.0.0.1", port))?;
    let addr = listener.local_addr()?;
    let render = Arc::new(render);
    std::thread::Builder::new()
        .name(format!("bazelfs-metrics-{port}"))
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                let render = Arc::clone(&render);
                std::thread::spawn(move || handle_http_conn(stream, &*render));
            }
        })?;
    Ok(addr)
}

fn is_loopback_host(host: &[u8], port: u16, strict_ip_only: bool) -> bool {
    let ip_port = format!("127.0.0.1:{port}");
    if host == b"127.0.0.1" || host == ip_port.as_bytes() {
        return true;
    }
    if strict_ip_only {
        return false;
    }
    let localhost_port = format!("localhost:{port}");
    let v6_port = format!("[::1]:{port}");
    host.eq_ignore_ascii_case(b"localhost")
        || host.eq_ignore_ascii_case(localhost_port.as_bytes())
        || host == b"[::1]"
        || host == v6_port.as_bytes()
}

fn handle_http_conn<F>(mut stream: TcpStream, render: &F)
where
    F: Fn(&str, &str) -> HttpReply,
{
    let Ok(peer) = stream.peer_addr() else { return };
    if !peer.ip().is_loopback() {
        return;
    }
    let local_port = stream.local_addr().map(|a| a.port()).unwrap_or(0);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    // Control requests are bodyless. Wait for complete, bounded headers even over split reads.
    let mut buf = [0u8; 8192];
    let mut used = 0;
    let (status, ctype, body) = loop {
        let Ok(n) = stream.read(&mut buf[used..]) else { return };
        if n == 0 { return; }
        used += n;
        let mut headers = [httparse::EMPTY_HEADER; 48];
        let mut req = httparse::Request::new(&mut headers);
        match req.parse(&buf[..used]) {
            Ok(httparse::Status::Partial) => continue,
            Err(_) => break (400, TEXT, "invalid HTTP request\n".into()),
            Ok(httparse::Status::Complete(_)) => {}
        }
        let method = req.method.unwrap_or_default();
        // Reject non-loopback Host headers on every request (DNS-rebinding defense)
        // and block browser-originated POSTs carrying an Origin header.
        let strict_ip = method == "POST";
        let host_ok = req.headers.iter().any(|h| {
            h.name.eq_ignore_ascii_case("host") && is_loopback_host(h.value, local_port, strict_ip)
        });
        let has_origin = req.headers.iter().any(|h| h.name.eq_ignore_ascii_case("origin"));
        if !host_ok || (method == "POST" && has_origin) {
            break (403, TEXT, "local requests only\n".into());
        }
        break render(method, req.path.unwrap_or_default());
    };
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let extra_headers = if ctype == HTML {
        "X-Frame-Options: DENY\r\nContent-Security-Policy: frame-ancestors 'none'\r\n"
    } else {
        ""
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
}

/// Fetches a local HTTP/1.1 endpoint (e.g., `127.0.0.1:9109/metrics`) with a short timeout.
pub fn fetch_local_http(port: u16, path: &str) -> Option<String> {
    let (status, body) = local_http(port, "GET", path)?;
    (status == 200).then_some(body)
}

fn local_http(port: u16, method: &str, path: &str) -> Option<(u16, String)> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().ok()?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500)).ok()?;
    let timeout = if method == "POST" { 30 } else { 2 };
    stream.set_read_timeout(Some(Duration::from_secs(timeout))).ok()?;
    let req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;
    let (head, body) = raw.split_once("\r\n\r\n")?;
    Some((head.split_whitespace().nth(1)?.parse().ok()?, body.to_string()))
}

pub type HttpReply = (u16, &'static str, String);
const TEXT: &str = "text/plain; charset=utf-8";
const PROM: &str = "text/plain; version=0.0.4; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";
const DASHBOARD_HTML: &str = include_str!("dashboard.html");

/// The extension alone owns the live store and writes the cap before acknowledging it.
pub fn extension_http(method: &str, path: &str, metrics: &ExtensionMetrics, core: &FsCore) -> HttpReply {
    match (method, path) {
        ("GET", "/healthz") => (200, TEXT, "ok\n".into()),
        ("GET", "/metrics" | "/") => (200, PROM, metrics.render_prometheus(core)),
        ("POST", "/config/gc") => {
            let (blobs, bytes) = core.cas().run_gc();
            (200, TEXT, format!("evicted_blobs={blobs} freed_bytes={bytes}\n"))
        }
        ("POST", p) if p.split('?').next() == Some("/config/cas-cap") => {
            let gib = p.strip_prefix("/config/cas-cap?gib=")
                .and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            match core.cas().set_cap_gib(gib) {
                Ok(()) => (200, TEXT, format!("cap_gib={gib}\n")),
                Err(FsError::InvalidInput) => (400, TEXT, "Expected ?gib=1 through 1024.\n".into()),
                Err(FsError::PermissionDenied) => (409, TEXT, "BAZELFS_CAS_MAX_BYTES overrides the cache cap.\n".into()),
                Err(_) => (500, TEXT, "Could not save the cache cap.\n".into()),
            }
        }
        _ => (404, TEXT, "not found\n".into()),
    }
}

/// Callback implementing exclusive zero-copy clone (e.g., APFS `clonefile()` into a brand-new path,
/// with `create_new(true)` + `io::copy` fallback — NEVER overwriting an existing destination, F1/B35).
pub type CloneOrCopyFn = Arc<dyn Fn(&Path, &Path) -> std::io::Result<()> + Send + Sync>;

/// Resolves the effective host proxy HTTP port for `<cas_root>` (F15):
/// 1. `BAZELFS_METRICS_PORT` env var (0 = disabled)
/// 2. `<cas_root>/proxy_metrics_port` written by `bazel.fskit --serve` before mount & on proxy start (0 = disabled)
/// 3. `metrics_port` field in `<cas_root>/config.json` or `devfs.json`
/// 4. Default `9108`.
pub fn resolve_proxy_metrics_port(cas_root: &Path) -> u16 {
    if let Ok(v) = std::env::var("BAZELFS_METRICS_PORT")
        && let Ok(p) = v.trim().parse::<u16>()
    {
        return p;
    }
    if let Ok(text) = std::fs::read_to_string(cas_root.join("proxy_metrics_port"))
        && let Ok(p) = text.trim().parse::<u16>()
    {
        return p;
    }
    for name in ["config.json", "devfs.json"] {
        if let Ok(text) = std::fs::read_to_string(cas_root.join(name))
            && let Some(p) = extract_json_u16_field(&text, "metrics_port")
        {
            return p;
        }
    }
    9108
}

/// Loopback candidate stager used by the sandboxed FSKit extension to ask the unsandboxed host proxy
/// to stage a blob from Bazel's `--disk_cache/cas/` into `<cas_root>/tmp/<name>`.
/// The host NEVER writes into `blobs/`; `CasStore` verifies SHA-256 + size and publishes (F1/F6).
pub struct HttpDiskCachePromoter {
    fixed_port: Option<u16>,
    cas_root: Option<PathBuf>,
}

impl HttpDiskCachePromoter {
    pub fn new(proxy_metrics_port: u16) -> Self {
        Self { fixed_port: Some(proxy_metrics_port), cas_root: None }
    }

    /// Dynamically resolves `<cas_root>/proxy_metrics_port` on cold misses so host `--metrics-port`
    /// overrides (including `0` = disabled) and restarts take effect without remounting (F15).
    pub fn from_cas_root(cas_root: PathBuf) -> Self {
        Self { fixed_port: None, cas_root: Some(cas_root) }
    }

    fn effective_port(&self) -> u16 {
        if let Some(p) = self.fixed_port {
            return p;
        }
        self.cas_root.as_deref().map(resolve_proxy_metrics_port).unwrap_or(0)
    }
}

impl LocalCasPromoter for HttpDiskCachePromoter {
    fn stage_candidate(&self, blob: BlobId) -> Option<String> {
        let port = self.effective_port();
        if port == 0 {
            return None;
        }
        let path = format!("/internal/promote-disk-cache?sha256={}&size={}", blob.hex(), blob.size);
        match local_http(port, "POST", &path) {
            Some((200, body)) => {
                let name = body.trim();
                (!name.is_empty()).then(|| name.to_string())
            }
            _ => None,
        }
    }
}

/// Quote- and inline-comment-aware `.bazelrc` parser extracting `--disk_cache=<path>` and
/// `--disk_cache <path>` values (F15).
pub fn parse_bazelrc_disk_caches(rc: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in rc.lines() {
        let mut tokens: Vec<String> = Vec::new();
        let mut cur = String::new();
        let mut in_token = false;
        let mut quote: Option<char> = None;
        let mut chars = line.chars().peekable();
        while let Some(c) = chars.next() {
            match quote {
                Some(q) => {
                    if c == '\\' && q == '"'
                        && let Some(next) = chars.next()
                    {
                        cur.push(next);
                        continue;
                    }
                    if c == q {
                        quote = None;
                    } else {
                        cur.push(c);
                    }
                }
                None => match c {
                    '#' => break,
                    '"' | '\'' => {
                        quote = Some(c);
                        in_token = true;
                    }
                    '\\' => {
                        if let Some(next) = chars.next() {
                            cur.push(next);
                            in_token = true;
                        }
                    }
                    c if c.is_whitespace() => {
                        if in_token {
                            tokens.push(std::mem::take(&mut cur));
                            in_token = false;
                        }
                    }
                    _ => {
                        cur.push(c);
                        in_token = true;
                    }
                },
            }
        }
        if in_token {
            tokens.push(cur);
        }
        let mut i = 0;
        while i < tokens.len() {
            if let Some(val) = tokens[i].strip_prefix("--disk_cache=") {
                if !val.is_empty() {
                    out.push(val.to_string());
                }
            } else if tokens[i] == "--disk_cache" && i + 1 < tokens.len() {
                if !tokens[i + 1].is_empty() && !tokens[i + 1].starts_with('-') {
                    out.push(tokens[i + 1].clone());
                }
                i += 1;
            }
            i += 1;
        }
    }
    out
}

/// Discovers local Bazel `--disk_cache` roots (containing `cas/`) from env, `config.json`,
/// `~/.bazelrc`, and the macOS default `~/Library/Caches/bazel-disk-cache`.
pub fn discover_bazel_disk_caches(cas_root: Option<&Path>) -> Vec<PathBuf> {
    let home = std::env::var("HOME").ok().map(PathBuf::from);
    let expand = |raw: &str| -> PathBuf {
        let trimmed = raw.trim();
        if let Some(rest) = trimmed.strip_prefix("~/")
            && let Some(h) = &home
        {
            return h.join(rest);
        }
        if trimmed == "~"
            && let Some(h) = &home
        {
            return h.clone();
        }
        PathBuf::from(trimmed)
    };
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(env_val) = std::env::var("BAZELFS_DISK_CACHE") {
        for part in env_val.split(':').filter(|s| !s.trim().is_empty()) {
            candidates.push(expand(part));
        }
    }
    if let Some(cr) = cas_root {
        for name in ["config.json", "devfs.json"] {
            if let Ok(text) = std::fs::read_to_string(cr.join(name))
                && let Some(val) = extract_json_string_field(&text, "disk_cache")
            {
                candidates.push(expand(&val));
            }
        }
    }
    if let Some(h) = &home {
        if let Ok(rc) = std::fs::read_to_string(h.join(".bazelrc")) {
            for val in parse_bazelrc_disk_caches(&rc) {
                candidates.push(expand(&val));
            }
        }
        candidates.push(h.join("Library/Caches/bazel-disk-cache"));
    }
    let mut out = Vec::new();
    for p in candidates {
        if p.join("cas").is_dir() && !out.contains(&p) {
            out.push(p);
        }
    }
    out
}

/// RFC 8259 conforming JSON string/u16 extractor for config files outside the TCB (F15):
/// decodes full UTF-8, `\uXXXX` escapes + UTF-16 surrogate pairs, skips nested values structurally,
/// and validates complete JSON integer tokens without pulling `serde_json` into the workspace.
struct JsonCursor<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(src: &'a str) -> Self { Self { src, pos: 0 } }
    fn rest(&self) -> &'a str { &self.src[self.pos..] }
    fn peek(&self) -> Option<char> { self.rest().chars().next() }
    fn next_char(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }
    fn skip_ws(&mut self) {
        while let Some(ch) = self.peek() {
            if matches!(ch, ' ' | '\t' | '\n' | '\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }
    fn parse_hex4(&mut self) -> Option<u16> {
        let mut val = 0u16;
        for _ in 0..4 {
            let d = self.next_char()?.to_digit(16)? as u16;
            val = (val << 4) | d;
        }
        Some(val)
    }
    fn parse_string(&mut self) -> Option<String> {
        if self.next_char()? != '"' { return None; }
        let mut out = String::new();
        while let Some(ch) = self.next_char() {
            match ch {
                '"' => return Some(out),
                c if (c as u32) < 0x20 => return None,
                '\\' => match self.next_char()? {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    '/' => out.push('/'),
                    'b' => out.push('\u{0008}'),
                    'f' => out.push('\u{000C}'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'u' => {
                        let u1 = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&u1) {
                            if self.next_char()? != '\\' || self.next_char()? != 'u' { return None; }
                            let u2 = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&u2) { return None; }
                            let cp = 0x10000 + (((u1 as u32 - 0xD800) << 10) | (u2 as u32 - 0xDC00));
                            out.push(char::from_u32(cp)?);
                        } else if (0xDC00..=0xDFFF).contains(&u1) {
                            return None;
                        } else {
                            out.push(char::from_u32(u1 as u32)?);
                        }
                    }
                    _ => return None,
                },
                other => out.push(other),
            }
        }
        None
    }
    fn parse_number_token(&mut self) -> Option<&'a str> {
        let start = self.pos;
        if self.peek() == Some('-') { self.next_char(); }
        match self.next_char()? {
            '0' => {}
            '1'..='9' => while matches!(self.peek(), Some('0'..='9')) { self.next_char(); },
            _ => return None,
        }
        if self.peek() == Some('.') {
            self.next_char();
            if !matches!(self.next_char(), Some('0'..='9')) { return None; }
            while matches!(self.peek(), Some('0'..='9')) { self.next_char(); }
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            self.next_char();
            if matches!(self.peek(), Some('+' | '-')) { self.next_char(); }
            if !matches!(self.next_char(), Some('0'..='9')) { return None; }
            while matches!(self.peek(), Some('0'..='9')) { self.next_char(); }
        }
        let tok = &self.src[start..self.pos];
        // Complete token boundary check: next char must be JSON delimiter, whitespace, or EOF.
        if let Some(next) = self.peek()
            && !matches!(next, ' ' | '\t' | '\n' | '\r' | ',' | '}' | ']')
        {
            return None;
        }
        Some(tok)
    }
    fn skip_value(&mut self, depth: usize) -> Option<()> {
        if depth > 64 { return None; }
        self.skip_ws();
        match self.peek()? {
            '"' => { self.parse_string()?; Some(()) }
            '{' => {
                self.next_char();
                self.skip_ws();
                if self.peek() == Some('}') { self.next_char(); return Some(()); }
                loop {
                    self.skip_ws();
                    self.parse_string()?;
                    self.skip_ws();
                    if self.next_char()? != ':' { return None; }
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.next_char()? {
                        ',' => continue,
                        '}' => return Some(()),
                        _ => return None,
                    }
                }
            }
            '[' => {
                self.next_char();
                self.skip_ws();
                if self.peek() == Some(']') { self.next_char(); return Some(()); }
                loop {
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.next_char()? {
                        ',' => continue,
                        ']' => return Some(()),
                        _ => return None,
                    }
                }
            }
            't' => self.rest().starts_with("true").then(|| self.pos += 4),
            'f' => self.rest().starts_with("false").then(|| self.pos += 5),
            'n' => self.rest().starts_with("null").then(|| self.pos += 4),
            '-' | '0'..='9' => { self.parse_number_token()?; Some(()) }
            _ => None,
        }
    }
}

/// Parses and validates an entire top-level JSON object (RFC 8259) and returns the extracted
/// value for `target_key` ONLY if the complete document is structurally valid with no trailing junk.
fn parse_top_level_json_field<T>(
    json: &str,
    target_key: &str,
    mut extract: impl FnMut(&mut JsonCursor<'_>) -> Option<T>,
) -> Option<T> {
    let mut c = JsonCursor::new(json);
    c.skip_ws();
    if c.next_char()? != '{' { return None; }
    c.skip_ws();
    let mut found: Option<T> = None;
    if c.peek() == Some('}') {
        c.next_char();
    } else {
        loop {
            c.skip_ws();
            let key = c.parse_string()?;
            c.skip_ws();
            if c.next_char()? != ':' { return None; }
            c.skip_ws();
            if key == target_key {
                let start = c.pos;
                if let Some(v) = extract(&mut c) {
                    found = Some(v);
                } else {
                    c.pos = start;
                    c.skip_value(1)?;
                    found = None;
                }
            } else {
                c.skip_value(1)?;
            }
            c.skip_ws();
            match c.next_char()? {
                ',' => continue,
                '}' => break,
                _ => return None,
            }
        }
    }
    c.skip_ws();
    if c.peek().is_some() {
        return None;
    }
    found
}

pub fn extract_json_string_field(json: &str, key: &str) -> Option<String> {
    parse_top_level_json_field(json, key, |c| {
        let s = c.parse_string()?;
        let t = s.trim();
        (!t.is_empty()).then(|| t.to_string())
    })
}

pub fn extract_json_u16_field(json: &str, key: &str) -> Option<u16> {
    parse_top_level_json_field(json, key, |c| {
        let tok = c.parse_number_token()?;
        if tok.bytes().all(|b| b.is_ascii_digit()) {
            tok.parse::<u16>().ok()
        } else {
            None
        }
    })
}

static PROMOTE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Exclusive file copy (`O_CREAT|O_EXCL`) that cleans up ONLY a destination it created (F1/B35).
pub(crate) fn exclusive_copy(src: &Path, dst: &Path) -> std::io::Result<()> {
    let mut reader = std::fs::File::open(src)?;
    let mut writer = std::fs::OpenOptions::new().write(true).create_new(true).open(dst)?;
    if let Err(e) = std::io::copy(&mut reader, &mut writer) {
        drop(writer);
        let _ = std::fs::remove_file(dst);
        return Err(e);
    }
    Ok(())
}

/// Sweeps stale `dc_<my_pid>_*` scratch files older than `max_age` left behind by timed-out HTTP handoffs (F1).
pub(crate) fn sweep_stale_own_candidates_older_than(tmp_dir: &Path, max_age: Duration) -> usize {
    let prefix = format!("dc_{}_", std::process::id());
    let Ok(rd) = std::fs::read_dir(tmp_dir) else { return 0; };
    let now = SystemTime::now();
    let mut removed = 0usize;
    for entry in rd.flatten() {
        let name = entry.file_name();
        if !name.to_string_lossy().starts_with(&prefix) {
            continue;
        }
        if let Ok(meta) = entry.metadata()
            && let Ok(mtime) = meta.modified()
            && now.duration_since(mtime).unwrap_or_default() >= max_age
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Sweeps stale `dc_<my_pid>_*` scratch files older than 60s (called periodically by proxy timer and opportunistically).
pub(crate) fn sweep_stale_own_candidates(tmp_dir: &Path) -> usize {
    sweep_stale_own_candidates_older_than(tmp_dir, Duration::from_secs(60))
}

/// Stages a local Bazel `--disk_cache/cas/` blob EXCLUSIVELY into `<cas_root>/tmp/dc_<pid>_<seq>`
/// and returns the opaque temp filename. NEVER touches `<cas_root>/blobs/` and NEVER unlinks an
/// unowned destination (B32/B34/B35/F1/F6).
fn stage_disk_cache_candidate(
    cas_root: &Path,
    disk_caches: &[PathBuf],
    sha256_hex: &str,
    size: u64,
    clone_fn: Option<&CloneOrCopyFn>,
) -> HttpReply {
    if sha256_hex.len() != 64 || !sha256_hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return (400, TEXT, "invalid sha256\n".into());
    }
    if size > MAX_FILE_SIZE {
        return (400, TEXT, "invalid size\n".into());
    }
    let shard = &sha256_hex[0..2];
    let tmp_dir = cas_root.join("tmp");
    if std::fs::create_dir_all(&tmp_dir).is_err() {
        return (500, TEXT, "failed to create tmp dir\n".into());
    }
    for dc in disk_caches {
        let src = dc.join("cas").join(shard).join(sha256_hex);
        let Ok(meta) = std::fs::metadata(&src) else { continue; };
        if !meta.is_file() || meta.len() != size {
            continue;
        }
        for _ in 0..16 {
            let seq = PROMOTE_SEQ.fetch_add(1, Ordering::Relaxed);
            if seq.is_multiple_of(64) {
                sweep_stale_own_candidates(&tmp_dir);
            }
            let name = format!("dc_{}_{seq}", std::process::id());
            let tmp = tmp_dir.join(&name);
            let staged = match clone_fn {
                Some(f) => f(&src, &tmp),
                None => exclusive_copy(&src, &tmp),
            };
            match staged {
                Ok(()) => {
                    let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o444));
                    return (200, TEXT, format!("{name}\n"));
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                // F1/B35: Clone/copy callback owns cleanup of any partially created destination;
                // NEVER unlink `tmp` here because destination ownership was not established.
                Err(_) => break,
            }
        }
    }
    (404, TEXT, "not in local disk_cache\n".into())
}

fn parse_promote_query(path: &str) -> Option<(&str, u64)> {
    let query = path.strip_prefix("/internal/promote-disk-cache?")?;
    let mut sha: Option<&str> = None;
    let mut size: Option<u64> = None;
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=')?;
        match k {
            "sha256" => sha = Some(v),
            "size" => size = v.parse::<u64>().ok(),
            _ => {}
        }
    }
    Some((sha?, size?))
}

#[cfg(test)]
pub(crate) fn proxy_http(
    method: &str, path: &str, ext_port: u16, metrics: &ProxyMetrics, cas_root: Option<&Path>,
) -> HttpReply {
    proxy_http_with_disk_cache(method, path, ext_port, metrics, cas_root, &[], None)
}

pub(crate) fn proxy_http_with_disk_cache(
    method: &str,
    path: &str,
    ext_port: u16,
    metrics: &ProxyMetrics,
    cas_root: Option<&Path>,
    disk_caches: &[PathBuf],
    clone_fn: Option<&CloneOrCopyFn>,
) -> HttpReply {
    let unavailable = || (503, TEXT, "fskit extension unreachable\n".into());
    match (method, path) {
        ("GET", "/" | "/dashboard") => (200, HTML, DASHBOARD_HTML.to_string()),
        ("GET", p) if p.starts_with("/?") || p.starts_with("/dashboard?") => {
            (200, HTML, DASHBOARD_HTML.to_string())
        }
        ("GET", "/healthz") => match fetch_local_http(ext_port, path) {
            Some(body) => (200, TEXT, body),
            None => unavailable(),
        },
        ("GET", "/metrics") => {
            let mut body = metrics.render_prometheus(cas_root);
            if let Some(ext) = fetch_local_http(ext_port, "/metrics") { body.push_str(&ext); }
            (200, PROM, body)
        }
        ("POST", p) if p.starts_with("/internal/promote-disk-cache?") => {
            let Some(cas) = cas_root else {
                return (404, TEXT, "no cas root configured\n".into());
            };
            let Some((sha, size)) = parse_promote_query(p) else {
                return (400, TEXT, "expected ?sha256=<64hex>&size=<u64>\n".into());
            };
            stage_disk_cache_candidate(cas, disk_caches, sha, size, clone_fn)
        }
        ("POST", p) if matches!(p.split('?').next(), Some("/config/cas-cap" | "/config/gc")) => {
            match local_http(ext_port, "POST", p) {
                Some((status, body)) => (status, TEXT, body),
                None => unavailable(),
            }
        }
        _ => (404, TEXT, "not found\n".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcb::cas::{CasStore, NoopFetcher};
    use std::fs;

    #[test]
    fn live_cas_controls_through_proxy() {
        let root = std::env::temp_dir().join(format!("devfs-http-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let store = Arc::new(CasStore::open_with_override(&root, None).unwrap());
        let core = Arc::new(FsCore::new(store.clone(), Arc::new(NoopFetcher), 501, 20));
        let weak = Arc::downgrade(&core);
        let metrics = ExtensionMetrics::new();
        let ext = spawn_http_metrics_server(0, move |method, path| {
            extension_http(method, path, &metrics, &weak.upgrade().unwrap())
        }).unwrap();
        let proxy_metrics = ProxyMetrics::new();
        let proxy = spawn_http_metrics_server(0, move |method, path| {
            proxy_http(method, path, ext.port(), &proxy_metrics, None)
        }).unwrap();
        let request = |method, path: &str| local_http(proxy.port(), method, path).unwrap();
        assert_eq!(request("GET", "/config/cas-cap?gib=1").0, 404);
        for invalid in ["0", "1025", "18446744073709551616", "-1", "1.5", ""] {
            assert_eq!(request("POST", &format!("/config/cas-cap?gib={invalid}")).0, 400);
        }
        assert_eq!(store.max_disk_bytes(), 25 << 30);
        assert!(!root.join("cas-cap-gib").exists());

        // A sparse file exercises a real over-cap scan without writing a GiB of data.
        let shard = root.join("blobs/aa");
        fs::create_dir(&shard).unwrap();
        let blob = shard.join("a".repeat(64));
        let create_blob = || fs::File::create(&blob).unwrap().set_len(2 << 30).unwrap();
        create_blob();
        assert_eq!(request("POST", "/config/cas-cap?gib=1").0, 200);
        assert!(!blob.exists());
        assert_eq!(store.evicted_stats(), (1, 2 << 30));
        assert_eq!(fs::read_to_string(root.join("cas-cap-gib")).unwrap(), "1\n");
        let metrics = fetch_local_http(proxy.port(), "/metrics").unwrap();
        for gauge in ["bazelfs_cas_max_bytes", "bazelfs_cas_max_disk_bytes"] {
            assert!(metrics.lines().any(|l| l == format!("{gauge} 1073741824")));
        }
        assert!(metrics.lines().any(|l| l.starts_with("bazelfs_extension_started_at_unix ")));
        #[cfg(unix)]
        assert!(metrics.lines().any(|l| l.starts_with("bazelfs_extension_binary_inode ")));
        let dashboard = fetch_local_http(proxy.port(), "/").unwrap();
        assert!(dashboard.contains("<!DOCTYPE html>") && dashboard.contains("bazel.fskit.app"));

        // Non-loopback Host header (DNS rebinding) must be rejected with 403 on GET too.
        let mut s = TcpStream::connect(("127.0.0.1", proxy.port())).unwrap();
        let req = format!("GET / HTTP/1.1\r\nHost: evil.example:{}\r\nConnection: close\r\n\r\n", proxy.port());
        s.write_all(req.as_bytes()).unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).unwrap();
        assert!(raw.starts_with("HTTP/1.1 403 Forbidden"));
        create_blob();
        assert_eq!(request("POST", "/config/gc").0, 200);
        assert!(!blob.exists());
        assert_eq!(store.evicted_stats(), (2, 4 << 30));
        assert_eq!(request("POST", "/config/cas-cap?gib=50").0, 200);
        assert_eq!(store.max_disk_bytes(), 50 << 30);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn host_proxy_disk_cache_promoter_clones_verifies_and_rejects_bad_queries() {
        let root = std::env::temp_dir().join(format!("devfs-dc-http-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let cas_root = root.join("cas");
        let dc_root = root.join("bazel-disk-cache");
        let payload = b"promoted-through-host-proxy-clonefile-hook".to_vec();
        let bid = BlobId::from_bytes(&payload);
        let hex = bid.hex();
        let dc_blob = dc_root.join("cas").join(&hex[0..2]).join(&hex);
        fs::create_dir_all(dc_blob.parent().unwrap()).unwrap();
        fs::write(&dc_blob, &payload).unwrap();

        let store = Arc::new(CasStore::open_with_override(&cas_root, None).unwrap());
        let proxy_metrics = ProxyMetrics::new();
        let cas_for_http = cas_root.clone();
        let dcs = vec![dc_root.clone()];
        let clone_calls = Arc::new(AtomicU64::new(0));
        let clone_calls_cb = Arc::clone(&clone_calls);
        let clone_fn: CloneOrCopyFn = Arc::new(move |src, dst| {
            clone_calls_cb.fetch_add(1, Ordering::SeqCst);
            exclusive_copy(src, dst)
        });
        let proxy = spawn_http_metrics_server(0, move |method, path| {
            proxy_http_with_disk_cache(
                method,
                path,
                0,
                &proxy_metrics,
                Some(&cas_for_http),
                &dcs,
                Some(&clone_fn),
            )
        })
        .unwrap();

        // Reject path traversal / bad hex / missing params with 400.
        assert_eq!(local_http(proxy.port(), "POST", "/internal/promote-disk-cache?sha256=../etc/passwd&size=10").unwrap().0, 400);
        assert_eq!(local_http(proxy.port(), "POST", "/internal/promote-disk-cache?sha256=deadbeef&size=10").unwrap().0, 400);
        assert_eq!(local_http(proxy.port(), "POST", &format!("/internal/promote-disk-cache?sha256={}&size=999", "0".repeat(64))).unwrap().0, 404);

        // Wire HttpDiskCachePromoter into CasStore and read with NoopFetcher -> 0 remote fetches!
        // Verify host proxy stages ONLY into `cas/tmp/` and CasStore is sole publisher into `blobs/` (F1).
        let (st, cand_name) = local_http(
            proxy.port(),
            "POST",
            &format!("/internal/promote-disk-cache?sha256={hex}&size={}", payload.len()),
        )
        .unwrap();
        assert_eq!(st, 200);
        let cand_name = cand_name.trim();
        assert!(cas_root.join("tmp").join(cand_name).is_file(), "host must stage into tmp/");
        assert!(!cas_root.join("blobs").join(&hex[0..2]).join(&hex).exists(), "F1: host must NEVER publish into blobs/!");
        fs::remove_file(cas_root.join("tmp").join(cand_name)).unwrap();

        store.set_local_promoter(Some(Arc::new(HttpDiskCachePromoter::new(proxy.port()))));
        let mut buf = vec![0u8; payload.len()];
        let n = store.read_slice_into(bid, 0, &mut buf, &NoopFetcher).unwrap();
        assert_eq!(&buf[..n], payload.as_slice());
        assert_eq!(clone_calls.load(Ordering::SeqCst), 2);
        assert_eq!(store.disk_cache_stats(), (1, payload.len() as u64));
        assert!(cas_root.join("blobs").join(&hex[0..2]).join(&hex).is_file());

        // T3 (F1/B35): exclusive_copy must NEVER overwrite a pre-existing sentinel file.
        let sentinel = root.join("sentinel.tmp");
        fs::write(&sentinel, b"DO_NOT_OVERWRITE").unwrap();
        assert_eq!(
            exclusive_copy(&dc_blob, &sentinel).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&sentinel).unwrap(), b"DO_NOT_OVERWRITE");

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn f15_bazelrc_and_top_level_json_parsers_handle_quotes_spaces_and_comments() {
        let rc = r#"
# build --disk_cache=/commented/out
build --disk_cache="/Volumes/Build Cache/bazel-disk-cache" # --disk_cache=/after/comment
build --disk_cache='/tmp/single quoted/dc'
build --disk_cache /tmp/two-token-dc
build --disk_cache=
build --disk_cache=/tmp/escaped\ path/dc
"#;
        assert_eq!(
            parse_bazelrc_disk_caches(rc),
            vec![
                "/Volumes/Build Cache/bazel-disk-cache",
                "/tmp/single quoted/dc",
                "/tmp/two-token-dc",
                "/tmp/escaped path/dc",
            ]
        );

        let json = r#"{
            "nested": { "disk_cache": "/wrong/nested", "metrics_port": 1111 },
            "arr": [{ "disk_cache": "/wrong/arr" }],
            "disk_cache": "/Users/stéf/café/日本語/\u0064\u0063/\uD83D\uDE80/escaped\"path",
            "metrics_port": 9208,
            "bad_float": 9108.5,
            "bad_overflow": 70000
        }"#;
        assert_eq!(
            extract_json_string_field(json, "disk_cache").as_deref(),
            Some("/Users/stéf/café/日本語/dc/🚀/escaped\"path")
        );
        assert_eq!(extract_json_u16_field(json, "metrics_port"), Some(9208));
        assert_eq!(extract_json_u16_field(json, "bad_float"), None);
        assert_eq!(extract_json_u16_field(json, "bad_overflow"), None);
        assert_eq!(extract_json_u16_field(r#"{"bad_prefix": 9108abc}"#, "bad_prefix"), None);
        assert_eq!(extract_json_u16_field(r#"{"bad_leading_zero": 09108}"#, "bad_leading_zero"), None);
        // Truncated or trailing-garbage JSON documents MUST be rejected in full (F15).
        assert_eq!(extract_json_u16_field(r#"{"metrics_port": 9108"#, "metrics_port"), None);
        assert_eq!(extract_json_u16_field(r#"{"metrics_port": 9108} trailing"#, "metrics_port"), None);
        assert_eq!(extract_json_string_field(r#"{"disk_cache": "/a/b", "broken":"#, "disk_cache"), None);

        // Dynamic `proxy_metrics_port` resolution honors explicit 0 (disabled) and live updates.
        let tmp = std::env::temp_dir().join(format!("devfs-port-resolve-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        fs::write(tmp.join("config.json"), r#"{"metrics_port": 9199}"#).unwrap();
        assert_eq!(resolve_proxy_metrics_port(&tmp), 9199);
        fs::write(tmp.join("proxy_metrics_port"), "0\n").unwrap();
        assert_eq!(resolve_proxy_metrics_port(&tmp), 0);
        fs::write(tmp.join("proxy_metrics_port"), "9288\n").unwrap();
        assert_eq!(resolve_proxy_metrics_port(&tmp), 9288);

        // Time-bounded own-candidate sweep removes abandoned `dc_<pid>_*` scratch files.
        let cand_dir = tmp.join("tmp");
        fs::create_dir_all(&cand_dir).unwrap();
        let own = cand_dir.join(format!("dc_{}_999999", std::process::id()));
        let other = cand_dir.join("dc_1_999999");
        fs::write(&own, b"abandoned").unwrap();
        fs::write(&other, b"other-pid").unwrap();
        assert_eq!(sweep_stale_own_candidates_older_than(&cand_dir, Duration::ZERO), 1);
        assert!(!own.exists());
        assert!(other.exists());
        fs::remove_dir_all(&tmp).unwrap();
    }
}
