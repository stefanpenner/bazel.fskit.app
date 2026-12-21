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

@MainActor
private final class MenuBarController: NSObject, NSMenuDelegate {
    private let statusItem: NSStatusItem
    private let menu = NSMenu()
    private let mountRoot: String
    private let listenPort: UInt16
    private let metricsPort: UInt16
    private let extMetricsPort: UInt16
    private let capFile: URL
    private let capMenu = NSMenu(title: "CAS Cache Cap")
    private let presets = [10, 25, 50, 100, 200]
    private var controlPending = false
    private let updater: SPUStandardUpdaterController?

    private let headerItem = NSMenuItem(title: "bazel.fskit.app", action: nil, keyEquivalent: "")
    private let mountInfoItem = NSMenuItem(title: "", action: nil, keyEquivalent: "")
    private let netItem = NSMenuItem(title: "Network avoided: —", action: nil, keyEquivalent: "")
    private let casItem = NSMenuItem(title: "CAS: —", action: nil, keyEquivalent: "")
    private let healthItem = NSMenuItem(title: "Views: —", action: nil, keyEquivalent: "")

    init(mountRoot: String, casRoot: String, listenPort: UInt16, metricsPort: UInt16, extMetricsPort: UInt16, updater: SPUStandardUpdaterController?) {
        self.mountRoot = mountRoot
        self.listenPort = listenPort
        self.metricsPort = metricsPort
        self.extMetricsPort = extMetricsPort
        self.capFile = URL(fileURLWithPath: casRoot).appendingPathComponent("cas-cap-gib")
        self.updater = updater
        self.statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.squareLength)
        super.init()

        if let btn = statusItem.button {
            let sym = NSImage(systemSymbolName: "externaldrive.connected.to.line.below", accessibilityDescription: "bazel.fskit.app")
                ?? NSImage(systemSymbolName: "internaldrive", accessibilityDescription: "bazel.fskit.app")
            sym?.isTemplate = true
            btn.image = sym
            btn.toolTip = "bazel.fskit.app — \(mountRoot)"
        }

        menu.delegate = self
        headerItem.isEnabled = false
        mountInfoItem.isEnabled = false
        mountInfoItem.title = "Mount: \(mountRoot)"
        netItem.isEnabled = false
        casItem.isEnabled = false
        healthItem.isEnabled = false

        menu.addItem(headerItem)
        menu.addItem(mountInfoItem)
        menu.addItem(netItem)
        menu.addItem(casItem)
        let capItem = menu.addItem(withTitle: capMenu.title, action: nil, keyEquivalent: "")
        capItem.submenu = capMenu
        for gib in presets {
            let title = gib == 25 ? "25 GiB (Default)" : "\(gib) GiB"
            let item = capMenu.addItem(withTitle: title, action: #selector(selectCap(_:)), keyEquivalent: "")
            item.tag = gib
            item.target = self
        }
        capMenu.addItem(withTitle: "Custom…", action: #selector(customCap), keyEquivalent: "").target = self
        capMenu.addItem(.separator())
        capMenu.addItem(withTitle: "Run GC Now", action: #selector(runGC), keyEquivalent: "").target = self
        menu.addItem(healthItem)
        menu.addItem(.separator())

        let openMount = NSMenuItem(title: "Open Mount Folder", action: #selector(openMountFolder), keyEquivalent: "o")
        openMount.target = self
        menu.addItem(openMount)

        let openProm = NSMenuItem(title: "Open Prometheus Metrics (:\(metricsPort))", action: #selector(openPrometheus), keyEquivalent: "m")
        openProm.target = self
        menu.addItem(openProm)

        let copyRc = NSMenuItem(title: "Copy ~/.bazelrc Snippet", action: #selector(copyBazelrc), keyEquivalent: "c")
        copyRc.target = self
        menu.addItem(copyRc)

        menu.addItem(.separator())
        if updater != nil {
            let checkUpd = NSMenuItem(title: "Check for Updates…", action: #selector(checkForUpdates), keyEquivalent: "u")
            checkUpd.target = self
            menu.addItem(checkUpd)
        }

        let restartItem = NSMenuItem(title: "Restart Proxy", action: #selector(restartProxy), keyEquivalent: "r")
        restartItem.target = self
        menu.addItem(restartItem)

        statusItem.menu = menu
    }

    func menuWillOpen(_ menu: NSMenu) {
        let ver = Bundle.main.object(forInfoDictionaryKey: "CFBundleShortVersionString") as? String ?? "0.3"
        guard let body = DevFSHostApp.fetchMetrics(port: metricsPort, path: "/metrics") else {
            headerItem.title = "bazel.fskit.app v\(ver)  [OFFLINE]"
            netItem.title = "Metrics unreachable on :\(metricsPort)"
            updateCapChecks(bytes: 0)
            casItem.title = "CAS: unavailable"
            healthItem.title = ""
            return
        }
        let lines = body.components(separatedBy: .newlines)
        let stagedBytes = DevFSHostApp.parseMetricValue(lines, name: "bazelfs_ros_staged_bytes_total")
        let netBytes = DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_network_fetch_bytes_total")
        let casLocal = DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_reads_total", labelMatch: "source=\"local\"")
        let casRemote = DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_reads_total", labelMatch: "source=\"remote\"")
        let casBlobs = UInt64(DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_disk_blobs"))
        let casBytes = DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_disk_bytes")
        let casCap = DevFSHostApp.casCapBytes(lines)
        updateCapChecks(bytes: casCap)
        let views = UInt64(DevFSHostApp.parseMetricValue(lines, name: "bazelfs_active_views"))
        let errs = UInt64(
            DevFSHostApp.sumMetric(lines, name: "bazelfs_vfs_errors_total")
                + DevFSHostApp.sumMetric(lines, name: "bazelfs_ros_errors_total")
                + DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_fetch_errors_total")
                + DevFSHostApp.parseMetricValue(lines, name: "bazelfs_cas_integrity_mismatches_total")
        )
        let statusTag = errs == 0 ? "OK" : "DEGRADED"
        headerItem.title = "bazel.fskit.app v\(ver)  [\(statusTag)]"
        if stagedBytes > 0 {
            let avoided = max(0.0, stagedBytes - netBytes)
            let pct = (avoided / stagedBytes) * 100.0
            netItem.title = String(format: "Network avoided: %.1f%% (%@)", pct, DevFSHostApp.fmtBytes(avoided))
        } else {
            netItem.title = "Network avoided: waiting for first build"
        }
        let totalReads = casLocal + casRemote
        let hitPct = totalReads > 0 ? (casLocal / totalReads) * 100.0 : 100.0
        let capStr = casCap > 0 ? " / \(DevFSHostApp.fmtBytes(casCap))" : ""
        casItem.title = String(format: "CAS: %llu blobs (%@%@) • %.1f%% local hit", casBlobs, DevFSHostApp.fmtBytes(casBytes), capStr, hitPct)
        healthItem.title = "Active views: \(views) • Errors: \(errs)"
    }

    private func updateCapChecks(bytes: Double) {
        let gib = bytes / 1_073_741_824
        let custom = gib > 0 && !presets.contains(where: { Double($0) == gib })
        for item in capMenu.items {
            if item.tag > 0 {
                item.state = Double(item.tag) == gib ? .on : .off
            } else if item.action == #selector(customCap) {
                item.state = custom ? .on : .off
            }
        }
    }

    @objc private func selectCap(_ sender: NSMenuItem) {
        submitControl(gib: sender.tag)
    }

    @objc private func customCap() {
        let alert = NSAlert()
        alert.messageText = "Custom CAS Cache Cap"
        alert.informativeText = "Enter a whole number from 1 to 1024 GiB."
        let field = NSTextField(frame: NSRect(x: 0, y: 0, width: 200, height: 24))
        field.placeholderString = "GiB"
        alert.accessoryView = field
        alert.window.initialFirstResponder = field
        alert.addButton(withTitle: "Apply")
        alert.addButton(withTitle: "Cancel")
        while alert.runModal() == .alertFirstButtonReturn {
            if let gib = Int(field.stringValue.trimmingCharacters(in: .whitespacesAndNewlines)),
               (1...1024).contains(gib) {
                submitControl(gib: gib)
                return
            }
            alert.informativeText = "Invalid cap. Enter a whole number from 1 to 1024 GiB."
            field.selectText(nil)
        }
    }

    @objc private func runGC() {
        submitControl(gib: nil)
    }

    private func showNotice(_ message: String) {
        let alert = NSAlert()
        alert.messageText = "CAS Cache"
        alert.informativeText = message
        alert.runModal()
    }

    private func submitControl(gib: Int?) {
        guard !controlPending else { NSSound.beep(); return }
        controlPending = true
        Task {
            defer { controlPending = false }
            let path = gib.map { "/config/cas-cap?gib=\($0)" } ?? "/config/gc"
            // The extension can be ready before the host proxy has bound its port.
            for port in [metricsPort, extMetricsPort] where port != 0 {
                guard let url = URL(string: "http://127.0.0.1:\(port)\(path)") else { continue }
                var request = URLRequest(url: url, timeoutInterval: 35)
                request.httpMethod = "POST"
                do {
                    let (data, response) = try await URLSession.shared.data(for: request)
                    let status = (response as? HTTPURLResponse)?.statusCode
                    if status == 503 || status == 404 { continue }
                    guard status == 200 else {
                        showNotice(String(decoding: data, as: UTF8.self))
                        return
                    }
                    if let gib { updateCapChecks(bytes: Double(gib) * 1_073_741_824) }
                    return
                } catch let error as URLError where error.code == .cannotConnectToHost {
                    continue
                } catch {
                    showNotice(error.localizedDescription)
                    return
                }
            }
            guard let gib else { showNotice("GC requires a running FSKit extension."); return }
            do {
                try "\(gib)\n".write(to: capFile, atomically: true, encoding: .utf8)
                showNotice("Live controls are unavailable. Saved \(gib) GiB for the next mount.")
            } catch {
                showNotice("Could not save the cap. \(error.localizedDescription)")
            }
        }
    }

    @objc private func openMountFolder() {
        NSWorkspace.shared.open(URL(fileURLWithPath: mountRoot))
    }

    @objc private func openPrometheus() {
        if let url = URL(string: "http://127.0.0.1:\(metricsPort)/metrics") {
            NSWorkspace.shared.open(url)
        }
    }

    @objc private func copyBazelrc() {
        let snippet = """
        startup --unix_digest_hash_attribute_name=devfs.sha256
        build --experimental_remote_output_service=grpc://127.0.0.1:\(listenPort)
        build --experimental_remote_output_service_output_path_prefix=\(mountRoot)
        """
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(snippet, forType: .string)
    }

    @objc private func checkForUpdates() {
        NSApplication.shared.activate(ignoringOtherApps: true)
        if let updater {
            updater.startUpdater()
            updater.checkForUpdates(nil)
        }
    }

    @objc private func restartProxy() {
        NSApplication.shared.terminate(nil)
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

        let isReleaseBuild = (Bundle.main.object(forInfoDictionaryKey: "BazelFSReleaseBuild") as? String) == "1"
        let enableAutoUpdate = ((isReleaseBuild && env["BAZELFS_NO_AUTO_UPDATE"] != "1")
            || env["BAZELFS_AUTO_UPDATE"] == "1")
            && Bundle.main.object(forInfoDictionaryKey: "SUFeedURL") != nil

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
            print("  auto_updates  : \(enableAutoUpdate ? "enabled" : "disabled (local dev build)")")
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
            mnt.arguments = ["-F", "-t", "bazelfs", "-o", "nobrowse", casRoot, mountRoot]
            try? mnt.run()
            mnt.waitUntilExit()
            if mnt.terminationStatus != 0 {
                fputs("bazel.fskit.app: mount -o nobrowse returned rc=\(mnt.terminationStatus), retrying without -o nobrowse\n", stderr)
                let fallback = Process()
                fallback.executableURL = URL(fileURLWithPath: "/sbin/mount")
                fallback.arguments = ["-F", "-t", "bazelfs", casRoot, mountRoot]
                try? fallback.run()
                fallback.waitUntilExit()
                if fallback.terminationStatus != 0 {
                    fputs("bazel.fskit.app: mount -F -t bazelfs failed (rc=\(fallback.terminationStatus))\n", stderr)
                    exit(fallback.terminationStatus)
                }
            }
        }

        fputs("bazel.fskit.app: serving ROS on 127.0.0.1:\(listenPort) -> 127.0.0.1:\(upstreamPort), Prometheus on http://127.0.0.1:\(metricsPort)/metrics (mnt=\(mountRoot))\n", stderr)
        let enableMenuBar = env["BAZELFS_NO_MENUBAR"] != "1"
        if enableAutoUpdate || enableMenuBar {
            Thread.detachNewThread {
                let rc = devfs_run_ros_proxy(listenPort, upstreamPort, mountRoot, casRoot, metricsPort, extMetricsPort)
                exit(rc)
            }
            MainActor.assumeIsolated {
                runBackgroundAppLoop(
                    mountRoot: mountRoot,
                    casRoot: casRoot,
                    extMetricsPort: extMetricsPort,
                    listenPort: listenPort,
                    metricsPort: metricsPort,
                    enableAutoUpdate: enableAutoUpdate,
                    enableMenuBar: enableMenuBar
                )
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
    private static func runBackgroundAppLoop(
        mountRoot: String,
        casRoot: String,
        extMetricsPort: UInt16,
        listenPort: UInt16,
        metricsPort: UInt16,
        enableAutoUpdate: Bool,
        enableMenuBar: Bool
    ) {
        let app = NSApplication.shared
        app.setActivationPolicy(.accessory)
        let hasFeed = Bundle.main.object(forInfoDictionaryKey: "SUFeedURL") != nil
        var delegate: SparkleDelegate? = nil
        var controller: SPUStandardUpdaterController? = nil
        if hasFeed {
            let d = SparkleDelegate(exitOnFinish: false, managedByLaunchd: true)
            delegate = d
            let c = SPUStandardUpdaterController(
                startingUpdater: false,
                updaterDelegate: d,
                userDriverDelegate: nil
            )
            c.updater.automaticallyChecksForUpdates = enableAutoUpdate
            if enableAutoUpdate {
                c.startUpdater()
            }
            controller = c
        }
        let menuBar = enableMenuBar
            ? MenuBarController(mountRoot: mountRoot, casRoot: casRoot, listenPort: listenPort,
                                metricsPort: metricsPort, extMetricsPort: extMetricsPort, updater: controller)
            : nil
        withExtendedLifetime((delegate, controller, menuBar)) {
            app.run()
        }
    }

    fileprivate static func fetchMetrics(port: UInt16, path: String) -> String? {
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

    fileprivate static func casCapBytes(_ lines: [String]) -> Double {
        let cap = parseMetricValue(lines, name: "bazelfs_cas_max_bytes")
        return cap > 0 ? cap : parseMetricValue(lines, name: "bazelfs_cas_max_disk_bytes")
    }

    fileprivate static func parseMetricValue(_ lines: [String], name: String, labelMatch: String? = nil) -> Double {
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

    fileprivate static func sumMetric(_ lines: [String], name: String) -> Double {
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

    fileprivate static func fmtBytes(_ b: Double) -> String {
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

    private static func sysctlInt32(_ name: String) -> Int32? {
        var val: Int32 = 0
        var size = MemoryLayout<Int32>.size
        if sysctlbyname(name, &val, &size, nil, 0) == 0 {
            return val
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
            if comm.hasSuffix("/BazelFSExtension") || comm == "BazelFSExtension" {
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
        let casMaxBytes = casCapBytes(lines)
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
            ("VFS readdir        ", "bazelfs_vfs_op_duration_seconds", "op=\"readdir\""),
            ("VFS rmdir          ", "bazelfs_vfs_op_duration_seconds", "op=\"rmdir\""),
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
        if let numV = sysctlInt32("kern.num_vnodes"), let maxV = sysctlInt32("kern.maxvnodes"), maxV > 0 {
            let pct = Double(numV) / Double(maxV) * 100.0
            let warn = pct >= 95.0 ? "  [FULL: slows FSKit 6x; use --nobuild_runfile_links or raise kern.maxvnodes]" : ""
            print(String(format: "  XNU vnodes (OS)    : %d / %d (%.1f%%)%@", numV, maxV, pct, warn))
        }
    }
}
