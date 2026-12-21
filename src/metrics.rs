//! SRE Golden 4 Signals (Latency, Traffic, Errors, Saturation) for `bazel.fskit.app`.
//!
//! 100% lock-free hot-path instrumentation (`AtomicU64` + fixed Prometheus histogram buckets)
//! exposed in standard Prometheus text exposition format (`0.0.4`) over HTTP (`/metrics`, `/healthz`).

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

pub(crate) fn proxy_http(
    method: &str, path: &str, ext_port: u16, metrics: &ProxyMetrics, cas_root: Option<&Path>,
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
}
