import AppKit
import Foundation
import Sparkle

private final class SparkleDelegate: NSObject, SPUUpdaterDelegate {
    private let exitOnFinish: Bool
    private let managedByLaunchd: Bool

    init(exitOnFinish: Bool, managedByLaunchd: Bool) {
        self.exitOnFinish = exitOnFinish
        self.managedByLaunchd = managedByLaunchd
    }

    func updaterShouldRelaunchApplication(_ updater: SPUUpdater) -> Bool {
        // Under launchd (KeepAlive=true), exiting lets launchd respawn `--serve` cleanly.
        !managedByLaunchd
    }

    func updater(
        _ updater: SPUUpdater,
        didFinishUpdateCycleFor updateCheck: SPUUpdateCheck,
        error: (any Error)?
    ) {
        if let error {
            fputs("bazel.fskit.app: Sparkle update check note: \(error.localizedDescription)\n", stderr)
        }
        if exitOnFinish {
            DispatchQueue.main.async {
                NSApplication.shared.terminate(nil)
            }
        }
    }
}

private struct HostJsonConfig: Decodable {
    var mount_root: String?
    var cas_root: String?
    var listen_port: UInt16?
    var ros_port: UInt16?
    var metrics_port: UInt16?
    var ext_metrics_port: UInt16?
}

@main
struct DevFSHostApp {
    private static func argValue(_ args: [String], _ flag: String) -> String? {
        guard let idx = args.firstIndex(of: flag), idx + 1 < args.count else { return nil }
        return args[idx + 1]
    }

    private static func expandPath(_ p: String) -> String {
        (p as NSString).expandingTildeInPath
    }

    static func main() {
        let args = CommandLine.arguments
        let env = ProcessInfo.processInfo.environment
        let home = FileManager.default.homeDirectoryForCurrentUser.path

        // Resolve CAS root first (CLI -> env -> default ~/.bazel/cas) so we can read config.json from it.
        var casRoot = expandPath(argValue(args, "--cas") ?? env["BAZELFS_CAS"] ?? "\(home)/.bazel/cas")
        var cfgPath: String? = nil
        var fileCfg = HostJsonConfig()
        for name in ["config.json", "devfs.json"] {
            let candidate = "\(casRoot)/\(name)"
            if let data = try? Data(contentsOf: URL(fileURLWithPath: candidate)),
               let parsed = try? JSONDecoder().decode(HostJsonConfig.self, from: data)
            {
                fileCfg = parsed
                cfgPath = candidate
                break
            }
        }
        if argValue(args, "--cas") == nil && env["BAZELFS_CAS"] == nil, let cfgCas = fileCfg.cas_root {
            casRoot = expandPath(cfgCas)
        }

        // Priority: CLI flags > env vars > config.json > defaults (~/.bazel/mnt)
        let mountRoot = expandPath(
            argValue(args, "--mount")
                ?? env["BAZELFS_MNT"]
                ?? fileCfg.mount_root
                ?? "\(home)/.bazel/mnt"
        )
        let listenPort = UInt16(argValue(args, "--port") ?? env["BAZELFS_PORT"] ?? "")
            ?? fileCfg.listen_port ?? 8980
        let upstreamPort = UInt16(argValue(args, "--upstream-port") ?? env["BAZELFS_UPSTREAM_PORT"] ?? "")
            ?? fileCfg.ros_port ?? 8981
        let metricsPort = UInt16(argValue(args, "--metrics-port") ?? env["BAZELFS_METRICS_PORT"] ?? "")
            ?? fileCfg.metrics_port ?? 9108
        let extMetricsPort = UInt16(env["BAZELFS_EXT_METRICS_PORT"] ?? "")
            ?? fileCfg.ext_metrics_port ?? 9109

        if args.contains("--config") {
            let feedURL = Bundle.main.object(forInfoDictionaryKey: "SUFeedURL") as? String ?? "(unset)"
            let pubKey = Bundle.main.object(forInfoDictionaryKey: "SUPublicEDKey") as? String ?? "(unset)"
            print("bazel.fskit.app effective configuration:")
            print("  config_file   : \(cfgPath ?? "(none — using defaults)")")
            print("  mount_root    : \(mountRoot)")
            print("  cas_root      : \(casRoot)")
            print("  listen_port   : \(listenPort)")
            print("  upstream_port : \(upstreamPort)")
            print("  metrics_port  : \(metricsPort)")
            print("  update_feed   : \(feedURL)")
            print("  update_ed_key : \(pubKey)")
            return
        }

        if args.contains("--check-updates") {
            MainActor.assumeIsolated {
                runInteractiveUpdateCheck()
            }
            return
        }

        if args.contains("--metrics") {
            guard let body = fetchMetrics(port: metricsPort, path: "/metrics") else {
                fputs("error: bazel.fskit.app metrics endpoint unreachable on 127.0.0.1:\(metricsPort)\n", stderr)
                exit(1)
            }
            print(body, terminator: "")
            return
        }

        if args.contains("--status") {
            printGolden4Status(metricsPort: metricsPort, mountRoot: mountRoot, casRoot: casRoot)
            return
        }

        guard args.contains("--serve") || env["BAZELFS_SERVE"] == "1" else {
            print("bazel.fskit.app — FSKit V3 Bazel Remote Output Service")
            print("  --serve               Mount \(mountRoot), run ROS proxy (:\(listenPort)) & Prometheus (:\(metricsPort))")
            print("  --status              Show live SRE Golden-4 dashboard (Latency, Traffic, Errors, Saturation)")
            print("  --metrics             Dump raw Prometheus metrics from http://127.0.0.1:\(metricsPort)/metrics")
            print("  --config              Show effective resolved paths, ports & Sparkle feed")
            print("  --check-updates       Check for signed updates via Sparkle 2")
            print("Options (override env vars & ~/.bazel/cas/config.json):")
            print("  --mount <path>        Mount directory (default: ~/.bazel/mnt, env: BAZELFS_MNT)")
            print("  --cas <path>          CAS & config directory (default: ~/.bazel/cas, env: BAZELFS_CAS)")
            print("  --port <u16>          Bazel ROS listen port (default: 8980, env: BAZELFS_PORT)")
            print("  --metrics-port <u16>  Prometheus HTTP port (default: 9108, env: BAZELFS_METRICS_PORT)")
            RunLoop.main.run(until: Date(timeIntervalSinceNow: 0.1))
            return
        }

        try? FileManager.default.createDirectory(atPath: casRoot, withIntermediateDirectories: true)
        try? FileManager.default.createDirectory(atPath: mountRoot, withIntermediateDirectories: true)

        // Mount bazelfs via FSKit V3 if not already mounted at mountRoot.
        let check = Process()
        check.executableURL = URL(fileURLWithPath: "/sbin/mount")
        let pipe = Pipe()
        check.standardOutput = pipe
        try? check.run()
        let out = String(data: pipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8) ?? ""
        check.waitUntilExit()
        if !out.contains(" on \(mountRoot) (bazelfs,") {
            let mnt = Process()
            mnt.executableURL = URL(fileURLWithPath: "/sbin/mount")
            mnt.arguments = ["-F", "-t", "bazelfs", casRoot, mountRoot]
            try? mnt.run()
            mnt.waitUntilExit()
            if mnt.terminationStatus != 0 {
                fputs("bazel.fskit.app: mount -F -t bazelfs failed (rc=\(mnt.terminationStatus))\n", stderr)
                exit(mnt.terminationStatus)
            }
        }

        fputs("bazel.fskit.app: serving ROS on 127.0.0.1:\(listenPort) -> 127.0.0.1:\(upstreamPort), Prometheus on http://127.0.0.1:\(metricsPort)/metrics (mnt=\(mountRoot))\n", stderr)
        if env["BAZELFS_NO_AUTO_UPDATE"] != "1"
            && Bundle.main.object(forInfoDictionaryKey: "SUFeedURL") != nil
        {
            Thread.detachNewThread {
                let rc = devfs_run_ros_proxy(listenPort, upstreamPort, mountRoot, casRoot, metricsPort, extMetricsPort)
                exit(rc)
            }
            MainActor.assumeIsolated {
                runBackgroundUpdaterLoop()
            }
        } else {
            let rc = devfs_run_ros_proxy(listenPort, upstreamPort, mountRoot, casRoot, metricsPort, extMetricsPort)
            exit(rc)
        }
    }

    @MainActor
    private static func runInteractiveUpdateCheck() {
        let app = NSApplication.shared
        app.setActivationPolicy(.accessory)
        let delegate = SparkleDelegate(exitOnFinish: true, managedByLaunchd: false)
        let controller = SPUStandardUpdaterController(
            startingUpdater: true,
            updaterDelegate: delegate,
            userDriverDelegate: nil
        )
        DispatchQueue.main.async {
            app.activate(ignoringOtherApps: true)
            controller.checkForUpdates(nil)
        }
        withExtendedLifetime((delegate, controller)) {
            app.run()
        }
    }

    @MainActor
    private static func runBackgroundUpdaterLoop() {
        let app = NSApplication.shared
        app.setActivationPolicy(.accessory)
        let delegate = SparkleDelegate(exitOnFinish: false, managedByLaunchd: true)
        let controller = SPUStandardUpdaterController(
            startingUpdater: true,
            updaterDelegate: delegate,
            userDriverDelegate: nil
        )
        withExtendedLifetime((delegate, controller)) {
            app.run()
        }
    }

    private static func fetchMetrics(port: UInt16, path: String) -> String? {
        guard let url = URL(string: "http://127.0.0.1:\(port)\(path)") else { return nil }
        let sem = DispatchSemaphore(value: 0)
        var result: String?
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 2
        let task = URLSession(configuration: cfg).dataTask(with: url) { data, _, _ in
            if let data { result = String(data: data, encoding: .utf8) }
            sem.signal()
        }
        task.resume()
        _ = sem.wait(timeout: .now() + 2.5)
        return result
    }

    private static func parseMetricValue(_ lines: [String], name: String, labelMatch: String? = nil) -> Double {
        for line in lines where !line.hasPrefix("#") && !line.isEmpty {
            if let lm = labelMatch {
                if line.hasPrefix("\(name){") && line.contains(lm) {
                    if let valStr = line.split(separator: " ").last, let v = Double(valStr) {
                        return v
                    }
                }
            } else if line.hasPrefix("\(name) ") {
                if let valStr = line.split(separator: " ").last, let v = Double(valStr) {
                    return v
                }
            }
        }
        return 0
    }

    private static func sumMetric(_ lines: [String], name: String) -> Double {
        var total = 0.0
        for line in lines where !line.hasPrefix("#") {
            if line.hasPrefix("\(name){") || line.hasPrefix("\(name) ") {
                if let valStr = line.split(separator: " ").last, let v = Double(valStr) {
                    total += v
                }
            }
        }
        return total
    }

    private static func histQuantilesMs(_ lines: [String], metric: String, labelMatch: String? = nil) -> (Double, Double, Double, UInt64)? {
        let bucketPrefix = "\(metric)_bucket{"
        var buckets: [(Double, Double)] = []
        var totalCount: Double = 0
        for line in lines where line.hasPrefix(bucketPrefix) {
            if let lm = labelMatch, !line.contains(lm) { continue }
            guard let leRange = line.range(of: "le=\"") else { continue }
            let after = line[leRange.upperBound...]
            guard let endQuote = after.firstIndex(of: "\"") else { continue }
            let leStr = String(after[..<endQuote])
            guard let valStr = line.split(separator: " ").last, let cnt = Double(valStr) else { continue }
            if leStr == "+Inf" {
                totalCount = cnt
            } else if let le = Double(leStr) {
                buckets.append((le, cnt))
            }
        }
        guard totalCount > 0 else { return nil }
        buckets.sort { $0.0 < $1.0 }
        func quantile(_ q: Double) -> Double {
            let target = q * totalCount
            var prevLe = 0.0
            var prevCnt = 0.0
            for (le, cnt) in buckets {
                if cnt >= target {
                    let frac = cnt > prevCnt ? (target - prevCnt) / (cnt - prevCnt) : 0.0
                    return (prevLe + frac * (le - prevLe)) * 1000.0
                }
                prevLe = le
                prevCnt = cnt
            }
            return (buckets.last?.0 ?? 0.0) * 1000.0
        }
        return (quantile(0.50), quantile(0.90), quantile(0.99), UInt64(totalCount))
    }

    private static func fmtBytes(_ b: Double) -> String {
        if b >= 1024 * 1024 * 1024 { return String(format: "%.2f GiB", b / (1024 * 1024 * 1024)) }
        if b >= 1024 * 1024 { return String(format: "%.1f MiB", b / (1024 * 1024)) }
        if b >= 1024 { return String(format: "%.1f KiB", b / 1024) }
        return "\(UInt64(b)) B"
    }

    private static func parseComment(_ lines: [String], prefix: String) -> String? {
        for line in lines where line.hasPrefix(prefix) {
            let val = line.dropFirst(prefix.count).trimmingCharacters(in: .whitespaces)
            if !val.isEmpty { return val }
        }
        return nil
    }

    private static func liveProcessRSSBytes() -> (ext: Double, host: Double) {
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/bin/ps")
        p.arguments = ["-axo", "rss=,comm="]
        let pipe = Pipe()
        p.standardOutput = pipe
        p.standardError = FileHandle.nullDevice
        try? p.run()
        let out = String(data: pipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8) ?? ""
        p.waitUntilExit()
        var extKB = 0.0
        var hostKB = 0.0
        for line in out.components(separatedBy: .newlines) {
            let trimmed = line.trimmingCharacters(in: .whitespaces)
            guard let sp = trimmed.firstIndex(where: { $0 == " " || $0 == "\t" }) else { continue }
            guard let kb = Double(trimmed[..<sp]) else { continue }
            let comm = trimmed[sp...].trimmingCharacters(in: .whitespaces)
            if comm.hasSuffix("/DevFSExtension") || comm == "DevFSExtension" {
                extKB += kb
            } else if comm.hasSuffix("/bazel.fskit") || comm == "bazel.fskit" {
                hostKB += kb
            }
        }
        return (extKB * 1024.0, hostKB * 1024.0)
    }

    private static func printGolden4Status(metricsPort: UInt16, mountRoot: String, casRoot: String) {
        let health = fetchMetrics(port: metricsPort, path: "/healthz")?.trimmingCharacters(in: .whitespacesAndNewlines) ?? "UNREACHABLE"
        guard let raw = fetchMetrics(port: metricsPort, path: "/metrics") else {
            fputs("bazel.fskit.app: OFFLINE (health=\(health), endpoint=http://127.0.0.1:\(metricsPort)/metrics)\n", stderr)
            exit(1)
        }
        let lines = raw.components(separatedBy: .newlines)

        let extUptime = parseMetricValue(lines, name: "bazelfs_extension_uptime_seconds")
        let buildsOk = UInt64(parseMetricValue(lines, name: "bazelfs_builds_total", labelMatch: "outcome=\"success\""))
        let buildsFail = UInt64(parseMetricValue(lines, name: "bazelfs_builds_total", labelMatch: "outcome=\"failed\""))

        let vfsOps = UInt64(sumMetric(lines, name: "bazelfs_vfs_ops_total"))
        let rosRpcs = UInt64(sumMetric(lines, name: "bazelfs_ros_rpcs_total"))
        let staged = UInt64(parseMetricValue(lines, name: "bazelfs_ros_staged_artifacts_total"))
        let stagedBytes = parseMetricValue(lines, name: "bazelfs_ros_staged_bytes_total")
        let xattrHits = UInt64(parseMetricValue(lines, name: "bazelfs_xattr_digest_hits_total"))
        let bytesRead = parseMetricValue(lines, name: "bazelfs_vfs_bytes_total", labelMatch: "direction=\"read\"")
        let bytesWritten = parseMetricValue(lines, name: "bazelfs_vfs_bytes_total", labelMatch: "direction=\"write\"")
        let casLocal = UInt64(parseMetricValue(lines, name: "bazelfs_cas_reads_total", labelMatch: "source=\"local\""))
        let casRemote = UInt64(parseMetricValue(lines, name: "bazelfs_cas_reads_total", labelMatch: "source=\"remote\""))
        let casNetBytes = parseMetricValue(lines, name: "bazelfs_cas_bytes_fetched_total")
        let negBusts = UInt64(parseMetricValue(lines, name: "bazelfs_vfs_neg_bust_paths_total"))

        let vfsErr = UInt64(sumMetric(lines, name: "bazelfs_vfs_errors_total"))
        let vfsEnoent = UInt64(parseMetricValue(lines, name: "bazelfs_vfs_enoent_total"))
        let vfsExpected = UInt64(parseMetricValue(lines, name: "bazelfs_vfs_expected_errnos_total"))
        let rosErr = UInt64(sumMetric(lines, name: "bazelfs_ros_errors_total"))
        let rosCancelled = UInt64(parseMetricValue(lines, name: "bazelfs_ros_cancelled_total"))
        let casErr = UInt64(parseMetricValue(lines, name: "bazelfs_cas_fetch_errors_total"))
        let integrityErr = UInt64(parseMetricValue(lines, name: "bazelfs_cas_integrity_mismatches_total"))
        let lastVfsErr = parseComment(lines, prefix: "# LAST_VFS_ERROR:")
        let lastRosErr = parseComment(lines, prefix: "# LAST_ROS_ERROR:")

        let inflightVfs = UInt64(parseMetricValue(lines, name: "bazelfs_inflight_vfs_ops"))
        let inflightRos = UInt64(parseMetricValue(lines, name: "bazelfs_inflight_ros_rpcs"))
        let inflightCas = UInt64(parseMetricValue(lines, name: "bazelfs_inflight_cas_fetches"))
        let views = UInt64(parseMetricValue(lines, name: "bazelfs_active_views"))
        let inodes = UInt64(parseMetricValue(lines, name: "bazelfs_inodes_total"))
        let negTracked = UInt64(parseMetricValue(lines, name: "bazelfs_neg_entries_tracked"))
        let negCap = max(1.0, parseMetricValue(lines, name: "bazelfs_neg_entries_cap"))
        let negEvicted = UInt64(parseMetricValue(lines, name: "bazelfs_neg_entries_evicted_total"))
        let dirtyMem = parseMetricValue(lines, name: "bazelfs_dirty_mem_bytes")
        let dirtyCap = max(1.0, parseMetricValue(lines, name: "bazelfs_dirty_mem_cap_bytes"))
        let dirtyDiskFiles = UInt64(parseMetricValue(lines, name: "bazelfs_dirty_disk_files"))
        let dirtySpills = UInt64(parseMetricValue(lines, name: "bazelfs_dirty_spills_total"))
        let casDiskBlobs = UInt64(parseMetricValue(lines, name: "bazelfs_cas_disk_blobs"))
        let casDiskBytes = parseMetricValue(lines, name: "bazelfs_cas_disk_bytes")
        let casMaxBytes = parseMetricValue(lines, name: "bazelfs_cas_max_disk_bytes")
        let casEvictedBlobs = UInt64(parseMetricValue(lines, name: "bazelfs_cas_evicted_blobs_total"))
        let casEvictedBytes = parseMetricValue(lines, name: "bazelfs_cas_evicted_bytes_total")
        let rss = liveProcessRSSBytes()

        let hitRate = (casLocal + casRemote) > 0 ? (Double(casLocal) / Double(casLocal + casRemote) * 100.0) : 100.0
        let avoidedPct = stagedBytes > 0 ? max(0.0, (1.0 - casNetBytes / stagedBytes) * 100.0) : 0.0

        print("bazel.fskit.app  [\(health.uppercased())]  uptime=\(String(format: "%.0fs", extUptime))  builds=\(buildsOk) ok / \(buildsFail) failed")
        print("  Mount : \(mountRoot)")
        let casCapStr = casMaxBytes > 0 ? " / \(fmtBytes(casMaxBytes)) cap" : ""
        let casGcStr = casEvictedBlobs > 0 ? ", gc_evicted=\(casEvictedBlobs) (\(fmtBytes(casEvictedBytes)))" : ""
        print("  CAS   : \(casRoot)/blobs  (\(casDiskBlobs) blobs, \(fmtBytes(casDiskBytes))\(casCapStr)\(casGcStr))")
        print("  Prom  : http://127.0.0.1:\(metricsPort)/metrics  (/healthz)")
        print("")
        print("1. LATENCY (p50 / p90 / p99)")
        for (title, m, lbl) in [
            ("ROS StageArtifacts ", "bazelfs_ros_rpc_duration_seconds", "method=\"StageArtifacts\""),
            ("ROS BatchStat      ", "bazelfs_ros_rpc_duration_seconds", "method=\"BatchStat\""),
            ("ROS FinalizeArt.   ", "bazelfs_ros_rpc_duration_seconds", "method=\"FinalizeArtifacts\""),
            ("VFS lookup         ", "bazelfs_vfs_op_duration_seconds", "op=\"lookup\""),
            ("VFS read           ", "bazelfs_vfs_op_duration_seconds", "op=\"read\""),
            ("VFS xattr(sha256)  ", "bazelfs_vfs_op_duration_seconds", "op=\"xattr\""),
            ("CAS remote fetch   ", "bazelfs_cas_fetch_duration_seconds", nil),
            ("XNU neg-dentry bust", "bazelfs_vfs_neg_bust_duration_seconds", nil),
        ] as [(String, String, String?)] {
            if let (p50, p90, p99, n) = histQuantilesMs(lines, metric: m, labelMatch: lbl) {
                print(String(format: "  %@ : %6.2f / %6.2f / %6.2f ms  (n=%llu)", title, p50, p90, p99, n))
            }
        }
        print("")
        print("2. TRAFFIC & SAVINGS")
        print("  VFS ops            : \(vfsOps)  (read=\(fmtBytes(bytesRead)), write=\(fmtBytes(bytesWritten)))")
        print("  ROS RPCs           : \(rosRpcs)  (staged=\(staged) files / \(fmtBytes(stagedBytes)), neg_busts=\(negBusts))")
        print("  CAS reads          : local=\(casLocal), remote=\(casRemote) (\(String(format: "%.1f%%", hitRate)) local hit) | net_fetched=\(fmtBytes(casNetBytes))")
        if stagedBytes > 0 {
            print("  Network avoided    : \(String(format: "%.1f%%", avoidedPct))  (\(fmtBytes(max(0, stagedBytes - casNetBytes))) never downloaded)")
        }
        print("  xattr(devfs.sha256): \(xattrHits) zero-read digest hits")
        print("")
        print("3. ERRORS")
        print("  VFS errors         : \(vfsErr)  (expected probes: \(vfsEnoent) ENOENT, \(vfsExpected) EEXIST/EROFS/ENOTEMPTY)")
        if let e = lastVfsErr { print("    last VFS error   : \(e)") }
        print("  ROS errors         : \(rosErr)  (client_cancelled=\(rosCancelled))")
        if let e = lastRosErr { print("    last ROS error   : \(e)") }
        print("  CAS fetch errors   : \(casErr)")
        print("  SHA-256 mismatches : \(integrityErr)")
        print("")
        print("4. SATURATION & MEMORY")
        print("  In-flight          : vfs=\(inflightVfs), ros=\(inflightRos), cas_fetch=\(inflightCas)")
        print("  Active views       : \(views) worktree views  (\(inodes) live inodes)")
        print("  Dirty RAM buffer   : \(fmtBytes(dirtyMem)) / \(fmtBytes(dirtyCap)) (\(String(format: "%.1f%%", dirtyMem / dirtyCap * 100.0))) | spilled_files=\(dirtyDiskFiles) (spills=\(dirtySpills))")
        print("  Process RSS        : extension=\(fmtBytes(rss.ext)), host_proxy=\(fmtBytes(rss.host))")
        print("  Neg-dentry table   : \(negTracked) / \(UInt64(negCap)) (\(String(format: "%.1f%%", Double(negTracked) / negCap * 100.0))) | fifo_evicted=\(negEvicted)")
    }
}
