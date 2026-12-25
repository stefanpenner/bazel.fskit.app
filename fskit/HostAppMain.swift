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

private struct RemountBlocker: Sendable {
    let pid: Int
    let command: String
}

private enum RemountError: Error, Sendable {
    case busy(mountRoot: String, detail: String, blockers: [RemountBlocker])
}

private struct DiskBinaryIdentity: Sendable, Equatable {
    let inode: UInt64
    let mtime: TimeInterval

    var signature: String { "\(inode):\(Int64(mtime.rounded()))" }
}

private struct MenuSnapshot: Sendable {
    var proxyOnline: Bool = false
    var extensionOnline: Bool = false
    var uptimeSecs: Double = 0
    var extStartedAtUnix: Double = 0
    var extBinaryInode: UInt64 = 0
    var extBinaryMtime: Double = 0
    var stagedBytes: Double = 0
    var netFetchedBytes: Double = 0
    var casLocal: Double = 0
    var casRemote: Double = 0
    var casDiskCacheHits: UInt64 = 0
    var casDiskCacheBytes: Double = 0
    var casBlobs: UInt64 = 0
    var casBytes: Double = 0
    var casCapBytes: Double = 0
    var dirtyMemBytes: Double = 0
    var dirtyMemCapBytes: Double = 0
    var activeViews: UInt64 = 0
    var inflightVfs: UInt64 = 0
    var inflightRos: UInt64 = 0
    var errors: UInt64 = 0
    var updateNeedsRemount: Bool = false
    var diskSignature: String? = nil

    static func parse(body: String, installedExt: DiskBinaryIdentity?) -> MenuSnapshot {
        var s = MenuSnapshot(proxyOnline: true)
        var casMaxBytes: Double = 0
        var casMaxDiskBytes: Double = 0
        var errTotal: Double = 0

        for rawLine in body.split(whereSeparator: \.isNewline) {
            if rawLine.isEmpty || rawLine.first == "#" { continue }
            guard let sp = rawLine.lastIndex(of: " ") else { continue }
            let key = rawLine[..<sp]
            let valStr = rawLine[rawLine.index(after: sp)...]

            if key == "bazelfs_extension_binary_inode" {
                s.extBinaryInode = UInt64(valStr) ?? 0
                continue
            }
            guard let val = Double(valStr) else { continue }

            if key == "bazelfs_extension_uptime_seconds" {
                s.extensionOnline = true
                s.uptimeSecs = val
            } else if key == "bazelfs_extension_started_at_unix" {
                s.extStartedAtUnix = val
            } else if key == "bazelfs_extension_binary_mtime_unix" {
                s.extBinaryMtime = val
            } else if key == "bazelfs_ros_staged_bytes_total" {
                s.stagedBytes = val
            } else if key == "bazelfs_cas_bytes_fetched_total" {
                s.netFetchedBytes = val
            } else if key == "bazelfs_cas_disk_cache_hits_total" {
                s.casDiskCacheHits = UInt64(max(0, val))
            } else if key == "bazelfs_cas_disk_cache_bytes_total" {
                s.casDiskCacheBytes = val
            } else if key == "bazelfs_cas_disk_blobs" {
                s.casBlobs = UInt64(max(0, val))
            } else if key == "bazelfs_cas_disk_bytes" {
                s.casBytes = val
            } else if key == "bazelfs_cas_max_bytes" {
                casMaxBytes = val
            } else if key == "bazelfs_cas_max_disk_bytes" {
                casMaxDiskBytes = val
            } else if key == "bazelfs_dirty_mem_bytes" {
                s.dirtyMemBytes = val
            } else if key == "bazelfs_dirty_mem_cap_bytes" {
                s.dirtyMemCapBytes = val
            } else if key == "bazelfs_active_views" {
                s.activeViews = UInt64(max(0, val))
            } else if key == "bazelfs_inflight_vfs_ops" {
                s.inflightVfs = UInt64(max(0, val))
            } else if key == "bazelfs_inflight_ros_rpcs" {
                s.inflightRos = UInt64(max(0, val))
            } else if key == "bazelfs_cas_fetch_errors_total"
                || key == "bazelfs_cas_integrity_mismatches_total"
                || key.hasPrefix("bazelfs_vfs_errors_total")
                || key.hasPrefix("bazelfs_ros_errors_total")
            {
                errTotal += val
            } else if key.hasPrefix("bazelfs_cas_reads_total{") {
                if key.contains("source=\"local\"") {
                    s.casLocal = val
                } else if key.contains("source=\"remote\"") {
                    s.casRemote = val
                }
            }
        }

        s.casCapBytes = casMaxBytes > 0 ? casMaxBytes : casMaxDiskBytes
        s.errors = UInt64(max(0, errTotal))

        // Detect an upgraded BazelFSExtension binary on disk vs the mounted extension process.
        // Prefers exact startup binary inode/mtime comparison (immune to Sparkle archive timestamps
        // and clock drift), falling back to `onDiskMtime > started + 2s` for older extensions.
        if s.extensionOnline, let disk = installedExt {
            s.diskSignature = disk.signature
            if s.extBinaryInode > 0 {
                let inodeChanged = disk.inode > 0 && disk.inode != s.extBinaryInode
                let mtimeChanged = s.extBinaryMtime > 0 && abs(disk.mtime - s.extBinaryMtime) > 1.5
                s.updateNeedsRemount = inodeChanged || mtimeChanged
            } else {
                let runningStartedAt: Double? = if s.extStartedAtUnix > 0 {
                    s.extStartedAtUnix
                } else if s.uptimeSecs > 0 {
                    Date().timeIntervalSince1970 - s.uptimeSecs
                } else {
                    nil
                }
                if let started = runningStartedAt, disk.mtime > started + 2.0 {
                    s.updateNeedsRemount = true
                }
            }
        }
        return s
    }
}

@MainActor
private final class MenuBarController: NSObject, NSMenuDelegate {
    private let statusItem: NSStatusItem
    private let menu = NSMenu()
    private let mountRoot: String
    private let casRoot: String
    private let listenPort: UInt16
    private let metricsPort: UInt16
    private let extMetricsPort: UInt16
    private let capFile: URL
    private let capMenu = NSMenu(title: "CAS Cache Cap")
    private let capMenuItem: NSMenuItem
    private let presets = [10, 25, 50, 100, 200]
    private var controlPending = false
    private var remountPending = false
    private let supervisor: MountSupervisor
    private var refreshInFlight = false
    private var promptedDiskSignature: String?
    private var lastSnapshot = MenuSnapshot()
    private var pollTimer: Timer?
    private let updater: SPUStandardUpdaterController?
    private let experimentalLocalReapi: Bool
    private let metricsSession: URLSession
    private let controlSession: URLSession

    private static let intFormatter: NumberFormatter = {
        let f = NumberFormatter()
        f.numberStyle = .decimal
        f.usesGroupingSeparator = true
        return f
    }()

    private let updateBannerItem = NSMenuItem(title: "Update Ready — Remount Volume…", action: #selector(remountFromBanner), keyEquivalent: "")
    private let updateBannerSep = NSMenuItem.separator()
    private let headerItem = NSMenuItem(title: "bazel.fskit.app", action: nil, keyEquivalent: "")
    private let casItem = NSMenuItem(title: "CAS Cache: loading…", action: nil, keyEquivalent: "")
    private let netItem = NSMenuItem(title: "Network Saved: —", action: nil, keyEquivalent: "")
    private let volumeItem = NSMenuItem(title: "Volume: —", action: nil, keyEquivalent: "")
    private let customCapItem = NSMenuItem(title: "Custom…", action: #selector(customCap), keyEquivalent: "")
    private let remountItem = NSMenuItem(title: "Remount Volume…", action: #selector(remountVolumeManual), keyEquivalent: "r")

    init(mountRoot: String, casRoot: String, listenPort: UInt16, metricsPort: UInt16, extMetricsPort: UInt16, updater: SPUStandardUpdaterController?, experimentalLocalReapi: Bool, supervisor: MountSupervisor) {
        self.supervisor = supervisor
        self.mountRoot = mountRoot
        self.casRoot = casRoot
        self.listenPort = listenPort
        self.metricsPort = metricsPort
        self.extMetricsPort = extMetricsPort
        self.capFile = URL(fileURLWithPath: casRoot).appendingPathComponent("cas-cap-gib")
        self.updater = updater
        self.experimentalLocalReapi = experimentalLocalReapi
        self.capMenuItem = NSMenuItem(title: capMenu.title, action: nil, keyEquivalent: "")

        let metricsCfg = URLSessionConfiguration.ephemeral
        metricsCfg.timeoutIntervalForRequest = 1.5
        metricsCfg.timeoutIntervalForResource = 2.0
        metricsCfg.waitsForConnectivity = false
        self.metricsSession = URLSession(configuration: metricsCfg)

        let controlCfg = URLSessionConfiguration.ephemeral
        controlCfg.timeoutIntervalForRequest = 35.0
        controlCfg.timeoutIntervalForResource = 40.0
        controlCfg.waitsForConnectivity = false
        self.controlSession = URLSession(configuration: controlCfg)

        self.statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.squareLength)
        super.init()

        updateStatusIcon(degraded: false, needsRemount: false)
        menu.delegate = self
        menu.autoenablesItems = false

        // Upgrade banner (hidden until a newer BazelFSExtension binary is detected on disk).
        updateBannerItem.target = self
        updateBannerItem.image = Self.tintedSymbol("arrow.triangle.2.circlepath.circle.fill", color: .systemOrange)
        updateBannerItem.isHidden = true
        updateBannerSep.isHidden = true
        menu.addItem(updateBannerItem)
        menu.addItem(updateBannerSep)

        // Status header + compact telemetry rows.
        headerItem.isEnabled = false
        casItem.isEnabled = false
        netItem.isEnabled = false
        volumeItem.isEnabled = false
        casItem.image = Self.templateSymbol("internaldrive")
        netItem.image = Self.templateSymbol("arrow.down.circle")
        volumeItem.image = Self.templateSymbol("gauge.with.dots.needle.33percent")
        menu.addItem(headerItem)
        menu.addItem(casItem)
        menu.addItem(netItem)
        menu.addItem(volumeItem)
        menu.addItem(.separator())

        // Cache & Volume controls.
        capMenuItem.image = Self.templateSymbol("slider.horizontal.3")
        capMenuItem.submenu = capMenu
        for gib in presets {
            let title = gib == 25 ? "25 GiB (Default)" : "\(gib) GiB"
            let item = capMenu.addItem(withTitle: title, action: #selector(selectCap(_:)), keyEquivalent: "")
            item.tag = gib
            item.target = self
        }
        customCapItem.target = self
        capMenu.addItem(customCapItem)
        capMenu.addItem(.separator())
        let gcItem = capMenu.addItem(withTitle: "Run Garbage Collection Now", action: #selector(runGC), keyEquivalent: "")
        gcItem.image = Self.templateSymbol("trash")
        gcItem.target = self
        menu.addItem(capMenuItem)

        remountItem.target = self
        remountItem.image = Self.templateSymbol("arrow.clockwise")
        menu.addItem(remountItem)
        menu.addItem(.separator())

        // Quick tools.
        let openMount = NSMenuItem(title: "Reveal Mount in Finder", action: #selector(openMountFolder), keyEquivalent: "o")
        openMount.image = Self.templateSymbol("folder")
        openMount.target = self
        menu.addItem(openMount)

        let copyRc = NSMenuItem(title: "Copy ~/.bazelrc Configuration", action: #selector(copyBazelrc), keyEquivalent: "c")
        copyRc.image = Self.templateSymbol("doc.on.clipboard")
        copyRc.target = self
        menu.addItem(copyRc)

        let openProm = NSMenuItem(title: "Open Metrics Dashboard", action: #selector(openPrometheus), keyEquivalent: "m")
        openProm.image = Self.templateSymbol("chart.xyaxis.line")
        openProm.target = self
        menu.addItem(openProm)

        if updater != nil {
            menu.addItem(.separator())
            let checkUpd = NSMenuItem(title: "Check for Updates…", action: #selector(checkForUpdates), keyEquivalent: "u")
            checkUpd.image = Self.templateSymbol("square.and.arrow.down")
            checkUpd.target = self
            menu.addItem(checkUpd)
        }

        statusItem.menu = menu
        applySnapshot(lastSnapshot)

        // Initial settle refresh (checks for upgraded extension on disk) + lightweight 10s background poll.
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: 1_500_000_000)
            await self?.refreshMetrics(promptIfStale: true)
        }
        let timer = Timer(timeInterval: 10.0, repeats: true) { [weak self] _ in
            Task { @MainActor [weak self] in
                await self?.refreshMetrics(promptIfStale: false)
            }
        }
        RunLoop.main.add(timer, forMode: .common)
        self.pollTimer = timer
    }

    deinit {
        pollTimer?.invalidate()
        metricsSession.invalidateAndCancel()
        controlSession.invalidateAndCancel()
    }

    private static func templateSymbol(_ name: String) -> NSImage? {
        guard let img = NSImage(systemSymbolName: name, accessibilityDescription: nil) else { return nil }
        img.isTemplate = true
        return img
    }

    private static func tintedSymbol(_ name: String, color: NSColor) -> NSImage? {
        guard let base = NSImage(systemSymbolName: name, accessibilityDescription: nil) else { return nil }
        let cfg = NSImage.SymbolConfiguration(paletteColors: [color])
        return base.withSymbolConfiguration(cfg) ?? base
    }

    private static func headerAttributed(_ title: String, subtitle: String) -> NSAttributedString {
        let out = NSMutableAttributedString(
            string: title,
            attributes: [
                .font: NSFont.systemFont(ofSize: 13, weight: .semibold),
                .foregroundColor: NSColor.labelColor,
            ]
        )
        out.append(NSAttributedString(
            string: "  \(subtitle)",
            attributes: [
                .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .regular),
                .foregroundColor: NSColor.secondaryLabelColor,
            ]
        ))
        return out
    }

    private static func detailAttributed(_ text: String) -> NSAttributedString {
        NSAttributedString(
            string: text,
            attributes: [
                .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .regular),
                .foregroundColor: NSColor.secondaryLabelColor,
            ]
        )
    }

    private static func fmtCount(_ n: UInt64) -> String {
        intFormatter.string(from: NSNumber(value: n)) ?? "\(n)"
    }

    private static func fmtCap(_ bytes: Double) -> String {
        let gib = bytes / 1_073_741_824.0
        if abs(gib - gib.rounded()) < 0.01 && gib >= 1.0 {
            return "\(Int(gib.rounded())) GiB"
        }
        return BazelFSHostApp.fmtBytes(bytes)
    }

    private func updateStatusIcon(degraded: Bool, needsRemount: Bool) {
        guard let btn = statusItem.button else { return }
        let symName = (degraded || needsRemount)
            ? "externaldrive.badge.exclamationmark"
            : "externaldrive.connected.to.line.below"
        let sym = NSImage(systemSymbolName: symName, accessibilityDescription: "bazel.fskit.app")
            ?? NSImage(systemSymbolName: "internaldrive", accessibilityDescription: "bazel.fskit.app")
        sym?.isTemplate = true
        btn.image = sym
        if needsRemount {
            btn.toolTip = "bazel.fskit.app — Update ready (remount required)"
        } else if degraded {
            btn.toolTip = "bazel.fskit.app — Attention needed (\(mountRoot))"
        } else {
            btn.toolTip = "bazel.fskit.app — \(mountRoot)"
        }
    }

    private static func installedExtensionIdentity() -> DiskBinaryIdentity? {
        let extBin = Bundle.main.bundleURL
            .appendingPathComponent("Contents/Extensions/BazelFSExtension.appex/Contents/MacOS/BazelFSExtension")
        guard let attrs = try? FileManager.default.attributesOfItem(atPath: extBin.path),
              let mtime = attrs[.modificationDate] as? Date
        else { return nil }
        let inode = (attrs[.systemFileNumber] as? NSNumber)?.uint64Value ?? 0
        return DiskBinaryIdentity(inode: inode, mtime: mtime.timeIntervalSince1970)
    }

    private static func fmtUptime(_ secs: Double) -> String {
        let s = max(0, Int(secs))
        if s >= 86400 { return "\(s / 86400)d \((s % 86400) / 3600)h" }
        if s >= 3600 { return "\(s / 3600)h \((s % 3600) / 60)m" }
        if s >= 60 { return "\(s / 60)m" }
        return "\(s)s"
    }

    /// Never blocks the main UI thread: opens instantly with cached state and refreshes asynchronously in place.
    func menuWillOpen(_ menu: NSMenu) {
        applySnapshot(lastSnapshot)
        Task { [weak self] in
            await self?.refreshMetrics(promptIfStale: false)
        }
    }

    private func refreshMetrics(promptIfStale: Bool) async {
        guard !refreshInFlight else { return }
        refreshInFlight = true

        guard let url = URL(string: "http://127.0.0.1:\(metricsPort)/metrics") else {
            refreshInFlight = false
            return
        }
        let diskExt = Self.installedExtensionIdentity()
        let session = self.metricsSession

        let snapshot: MenuSnapshot = await {
            do {
                let (data, response) = try await session.data(from: url)
                guard (response as? HTTPURLResponse)?.statusCode == 200,
                      let body = String(data: data, encoding: .utf8)
                else { return MenuSnapshot(proxyOnline: false) }
                return await Task.detached(priority: .userInitiated) {
                    MenuSnapshot.parse(body: body, installedExt: diskExt)
                }.value
            } catch {
                return MenuSnapshot(proxyOnline: false)
            }
        }()

        lastSnapshot = snapshot
        applySnapshot(snapshot)
        refreshInFlight = false

        if promptIfStale
            && snapshot.extensionOnline
            && snapshot.updateNeedsRemount
            && snapshot.diskSignature != promptedDiskSignature
            && ProcessInfo.processInfo.environment["BAZELFS_NO_REMOUNT_PROMPT"] != "1"
        {
            promptedDiskSignature = snapshot.diskSignature
            promptUpgradeRemount(snapshot: snapshot)
        }
    }

    private func applySnapshot(_ s: MenuSnapshot) {
        let ver = Bundle.main.object(forInfoDictionaryKey: "CFBundleShortVersionString") as? String ?? "0.3"
        updateBannerItem.isHidden = !s.updateNeedsRemount
        updateBannerSep.isHidden = !s.updateNeedsRemount
        remountItem.isEnabled = !remountPending
        if !remountPending {
            remountItem.title = s.extensionOnline ? "Remount Volume…" : "Mount Volume…"
        }

        guard s.proxyOnline else {
            headerItem.attributedTitle = Self.headerAttributed("bazel.fskit.app v\(ver)", subtitle: "Offline")
            headerItem.image = Self.tintedSymbol("xmark.circle.fill", color: .systemRed)
            casItem.attributedTitle = Self.detailAttributed("CAS Cache: unavailable")
            netItem.attributedTitle = Self.detailAttributed("Metrics unreachable on :\(metricsPort)")
            volumeItem.attributedTitle = Self.detailAttributed("Mount: \(mountRoot)")
            updateCapChecks(bytes: 0)
            updateStatusIcon(degraded: true, needsRemount: false)
            return
        }

        guard s.extensionOnline else {
            headerItem.attributedTitle = Self.headerAttributed("bazel.fskit.app v\(ver)", subtitle: "Not Mounted")
            headerItem.image = Self.tintedSymbol("exclamationmark.circle.fill", color: .systemOrange)
            casItem.attributedTitle = Self.detailAttributed("CAS Cache: \(Self.fmtCount(s.casBlobs)) blobs (\(BazelFSHostApp.fmtBytes(s.casBytes)))")
            netItem.attributedTitle = Self.detailAttributed("FSKit extension is not mounted")
            volumeItem.attributedTitle = Self.detailAttributed("Mount: \(mountRoot)")
            updateCapChecks(bytes: 0)
            updateStatusIcon(degraded: true, needsRemount: false)
            return
        }

        let vnodeInfo: (num: Int32, max: Int32, pct: Double)? = {
            guard let n = BazelFSHostApp.sysctlInt32("kern.num_vnodes"),
                  let m = BazelFSHostApp.sysctlInt32("kern.maxvnodes"), m > 0 else { return nil }
            return (n, m, Double(n) / Double(m) * 100.0)
        }()
        let vnodesFull = (vnodeInfo?.pct ?? 0.0) >= 95.0
        let degraded = s.errors > 0 || vnodesFull
        if s.errors > 0 {
            headerItem.attributedTitle = Self.headerAttributed("bazel.fskit.app v\(ver)", subtitle: "Degraded • \(s.errors) err")
            headerItem.image = Self.tintedSymbol("exclamationmark.triangle.fill", color: .systemOrange)
        } else if vnodesFull {
            headerItem.attributedTitle = Self.headerAttributed("bazel.fskit.app v\(ver)", subtitle: "Vnodes Full • up \(Self.fmtUptime(s.uptimeSecs))")
            headerItem.image = Self.tintedSymbol("exclamationmark.triangle.fill", color: .systemOrange)
        } else {
            headerItem.attributedTitle = Self.headerAttributed("bazel.fskit.app v\(ver)", subtitle: "Healthy • up \(Self.fmtUptime(s.uptimeSecs))")
            headerItem.image = Self.tintedSymbol("checkmark.circle.fill", color: .systemGreen)
        }
        updateStatusIcon(degraded: degraded, needsRemount: s.updateNeedsRemount)
        updateCapChecks(bytes: s.casCapBytes)

        let totalReads = s.casLocal + s.casRemote
        let hitPct = totalReads > 0 ? (s.casLocal / totalReads) * 100.0 : 100.0
        let capStr = s.casCapBytes > 0 ? " / \(Self.fmtCap(s.casCapBytes))" : ""
        let dcSuffix = s.casDiskCacheHits > 0
            ? " • \(Self.fmtCount(s.casDiskCacheHits)) disk-cache hits (\(BazelFSHostApp.fmtBytes(s.casDiskCacheBytes)))"
            : ""
        casItem.attributedTitle = Self.detailAttributed(String(
            format: "CAS Cache: %@%@ • %@ blobs (%.1f%% hit)%@",
            BazelFSHostApp.fmtBytes(s.casBytes),
            capStr,
            Self.fmtCount(s.casBlobs),
            hitPct,
            dcSuffix
        ))

        if s.stagedBytes > 0 {
            let avoided = max(0.0, s.stagedBytes - s.netFetchedBytes)
            let pct = (avoided / s.stagedBytes) * 100.0
            netItem.attributedTitle = Self.detailAttributed(String(
                format: "Network Saved: %.1f%% (%@ avoided)",
                pct,
                BazelFSHostApp.fmtBytes(avoided)
            ))
        } else {
            netItem.attributedTitle = Self.detailAttributed("Network Saved: waiting for first build")
        }

        let viewLabel = s.activeViews == 1 ? "1 view" : "\(s.activeViews) views"
        var volParts = ["Volume: \(viewLabel)"]
        if s.dirtyMemCapBytes > 0 {
            volParts.append("\(BazelFSHostApp.fmtBytes(s.dirtyMemBytes)) / \(Self.fmtCap(s.dirtyMemCapBytes)) RAM")
        }
        if let v = vnodeInfo, v.pct >= 90.0 {
            volParts.append(String(format: "vnodes %.0f%%", v.pct))
        }
        let inflight = s.inflightRos + s.inflightVfs
        if inflight > 0 {
            volParts.append("\(inflight) active")
        } else if s.errors > 0 {
            volParts.append("\(s.errors) errors")
        }
        volumeItem.attributedTitle = Self.detailAttributed(volParts.joined(separator: " • "))
    }

    private func updateCapChecks(bytes: Double) {
        let gib = Int((bytes / 1_073_741_824).rounded())
        let isCustom = gib > 0 && !presets.contains(gib)
        customCapItem.title = isCustom ? "Custom (\(gib) GiB)…" : "Custom…"
        customCapItem.state = isCustom ? .on : .off
        for item in capMenu.items where item.tag > 0 {
            item.state = item.tag == gib ? .on : .off
        }
    }

    private func promptUpgradeRemount(snapshot: MenuSnapshot) {
        NSApplication.shared.activate(ignoringOtherApps: true)
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "bazel.fskit.app Updated — Remount Required"
        var body = "A newer FSKit extension is installed on disk, but \(mountRoot) is still running the previous extension.\n\nRemount now to activate the update? Your cached CAS blobs are preserved."
        if snapshot.inflightRos > 0 || snapshot.inflightVfs > 0 {
            body += "\n\nNote: \(snapshot.inflightRos) ROS and \(snapshot.inflightVfs) VFS operations are currently in flight — choose Later if a Bazel build is running."
        }
        alert.informativeText = body
        alert.addButton(withTitle: "Remount Now")
        alert.addButton(withTitle: "Later")
        if alert.runModal() == .alertFirstButtonReturn {
            performRemount()
        }
    }

    @objc private func remountFromBanner() {
        promptUpgradeRemount(snapshot: lastSnapshot)
    }

    @objc private func remountVolumeManual() {
        if !lastSnapshot.extensionOnline {
            performRemount()
            return
        }
        NSApplication.shared.activate(ignoringOtherApps: true)
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "Remount \(mountRoot)?"
        var body = "Unmounts and remounts the Bazel FSKit volume so macOS loads the installed extension binary cleanly. Shared CAS blobs are preserved."
        if lastSnapshot.inflightRos > 0 || lastSnapshot.inflightVfs > 0 {
            body += "\n\nWarning: \(lastSnapshot.inflightRos) ROS and \(lastSnapshot.inflightVfs) VFS operations are currently active. Remounting during an active build may abort that build."
        }
        alert.informativeText = body
        alert.addButton(withTitle: "Remount")
        alert.addButton(withTitle: "Cancel")
        if alert.runModal() == .alertFirstButtonReturn {
            performRemount()
        }
    }

    private func performRemount(force: Bool = false) {
        guard !remountPending, let remount = supervisor.beginRemount(force: force) else { NSSound.beep(); return }
        remountPending = true
        remountItem.isEnabled = false
        remountItem.title = force ? "Force Remounting…" : "Remounting…"

        Task { [weak self] in
            let result: Result<Void, Error> = await Task.detached(priority: .userInitiated) {
                try remount()
            }.result

            guard let self else { return }
            self.remountPending = false
            self.remountItem.isEnabled = true

            switch result {
            case .success:
                // Wait briefly for the newly mounted extension to bind its metrics endpoint.
                for _ in 0..<8 {
                    try? await Task.sleep(nanoseconds: 400_000_000)
                    await self.refreshMetrics(promptIfStale: false)
                    if self.lastSnapshot.extensionOnline && !self.lastSnapshot.updateNeedsRemount {
                        break
                    }
                }
            case .failure(let error):
                self.applySnapshot(self.lastSnapshot)
                NSApplication.shared.activate(ignoringOtherApps: true)
                switch error {
                case RemountError.busy(let busyMnt, let detail, let blockers):
                    let alert = NSAlert()
                    alert.alertStyle = .warning
                    alert.messageText = "Volume Is Busy"
                    if blockers.isEmpty {
                        alert.informativeText = """
                        Could not unmount \(busyMnt): \(detail).

                        Stop any active Bazel builds or shells using that directory and click Retry, or use Force Remount.
                        """
                    } else {
                        let maxShown = 8
                        var lines = blockers.prefix(maxShown).map { "• \($0.command) (pid \($0.pid))" }
                        if blockers.count > maxShown {
                            lines.append("• …and \(blockers.count - maxShown) more")
                        }
                        alert.informativeText = """
                        Cannot unmount \(busyMnt) while active processes have files open inside it:

                        \(lines.joined(separator: "\n"))

                        Wait for them to finish and click Retry, or use Force Remount (active processes using the mount will be disrupted).
                        """
                    }
                    alert.addButton(withTitle: "Retry")
                    alert.addButton(withTitle: "Cancel")
                    let forceBtn = alert.addButton(withTitle: "Force Remount")
                    forceBtn.hasDestructiveAction = true
                    let resp = alert.runModal()
                    if resp == .alertFirstButtonReturn {
                        self.performRemount(force: false)
                        return
                    } else if resp == .alertThirdButtonReturn {
                        self.performRemount(force: true)
                        return
                    }
                case MountError.failed(let message):
                    let alert = NSAlert()
                    alert.alertStyle = .warning
                    alert.messageText = "Remount Failed"
                    alert.informativeText = message
                    alert.addButton(withTitle: "Retry")
                    alert.addButton(withTitle: "Cancel")
                    if alert.runModal() == .alertFirstButtonReturn {
                        self.performRemount(force: force)
                        return
                    }
                default:
                    let alert = NSAlert()
                    alert.alertStyle = .warning
                    alert.messageText = "Remount Failed"
                    alert.informativeText = error.localizedDescription
                    alert.runModal()
                }
                await self.refreshMetrics(promptIfStale: false)
            }
        }
    }

    @objc private func selectCap(_ sender: NSMenuItem) {
        submitControl(gib: sender.tag)
    }

    @objc private func customCap() {
        NSApplication.shared.activate(ignoringOtherApps: true)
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
        NSApplication.shared.activate(ignoringOtherApps: true)
        let alert = NSAlert()
        alert.messageText = "CAS Cache"
        alert.informativeText = message
        alert.runModal()
    }

    private func submitControl(gib: Int?) {
        guard !controlPending else { NSSound.beep(); return }
        controlPending = true
        capMenuItem.title = gib == nil ? "CAS Cache Cap (Running GC…)" : "CAS Cache Cap (Applying…)"
        Task { [weak self] in
            guard let self else { return }
            defer {
                self.controlPending = false
                self.capMenuItem.title = self.capMenu.title
            }
            let path = gib.map { "/config/cas-cap?gib=\($0)" } ?? "/config/gc"
            // The extension can be ready before the host proxy has bound its port.
            for port in [self.metricsPort, self.extMetricsPort] where port != 0 {
                guard let url = URL(string: "http://127.0.0.1:\(port)\(path)") else { continue }
                var request = URLRequest(url: url, timeoutInterval: 35)
                request.httpMethod = "POST"
                do {
                    let (data, response) = try await self.controlSession.data(for: request)
                    let status = (response as? HTTPURLResponse)?.statusCode
                    if status == 503 || status == 404 { continue }
                    guard status == 200 else {
                        self.showNotice(String(decoding: data, as: UTF8.self))
                        return
                    }
                    if let gib { self.updateCapChecks(bytes: Double(gib) * 1_073_741_824) }
                    await self.refreshMetrics(promptIfStale: false)
                    return
                } catch let error as URLError where error.code == .cannotConnectToHost {
                    continue
                } catch {
                    self.showNotice(error.localizedDescription)
                    return
                }
            }
            guard let gib else { self.showNotice("GC requires a running FSKit extension."); return }
            do {
                try "\(gib)\n".write(to: self.capFile, atomically: true, encoding: .utf8)
                self.showNotice("Live controls are unavailable. Saved \(gib) GiB for the next mount.")
            } catch {
                self.showNotice("Could not save the cap. \(error.localizedDescription)")
            }
        }
    }

    @objc private func openMountFolder() {
        NSWorkspace.shared.open(URL(fileURLWithPath: mountRoot))
    }

    @objc private func openPrometheus() {
        if let url = URL(string: "http://127.0.0.1:\(metricsPort)/") {
            NSWorkspace.shared.open(url)
        }
    }

    @objc private func copyBazelrc() {
        var lines = [
            "startup --unix_digest_hash_attribute_name=bazelfs.sha256",
            "build --experimental_remote_output_service=grpc://127.0.0.1:\(listenPort)",
            "build --experimental_remote_output_service_output_path_prefix=\(mountRoot)",
            "build --nobuild_runfile_links",
        ]
        if experimentalLocalReapi {
            lines.insert("build --remote_cache=grpc://127.0.0.1:\(listenPort)", at: 1)
        }
        let snippet = lines.joined(separator: "\n") + "\n"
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
}

private struct HostJsonConfig: Decodable {
    var mount_root: String?
    var cas_root: String?
    var listen_port: UInt16?
    var ros_port: UInt16?
    var metrics_port: UInt16?
    var ext_metrics_port: UInt16?
    var experimental_local_reapi: Bool?
}

@main
struct BazelFSHostApp {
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
        for name in ["config.json"] {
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
            ?? fileCfg.listen_port ?? DefaultPorts.hostListen
        let upstreamPort = UInt16(argValue(args, "--upstream-port") ?? env["BAZELFS_UPSTREAM_PORT"] ?? "")
            ?? fileCfg.ros_port ?? DefaultPorts.extensionRos
        let metricsPort = UInt16(argValue(args, "--metrics-port") ?? env["BAZELFS_METRICS_PORT"] ?? "")
            ?? fileCfg.metrics_port ?? 9108
        let extMetricsPort = UInt16(env["BAZELFS_EXT_METRICS_PORT"] ?? "")
            ?? fileCfg.ext_metrics_port ?? 9109
        let experimentalLocalReapi = args.contains("--experimental-local-reapi")
            || env["BAZELFS_EXPERIMENTAL_LOCAL_REAPI"] == "1"
            || (fileCfg.experimental_local_reapi ?? false)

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
            print("  local_reapi   : \(experimentalLocalReapi ? "enabled (experimental opt-in)" : "disabled (default)")")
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
            print("  --port <u16>                  Bazel ROS listen port (default: 8980, env: BAZELFS_PORT)")
            print("  --metrics-port <u16>          Prometheus HTTP port (default: 9108, env: BAZELFS_METRICS_PORT)")
            print("  --experimental-local-reapi    Enable opt-in local REAPI v2 cache on listen_port (env: BAZELFS_EXPERIMENTAL_LOCAL_REAPI=1)")
            print("--serve mounts a lost volume again. To keep it unmounted, create <cas>/\(MountPolicy.holdFileName).")
            RunLoop.main.run(until: Date(timeIntervalSinceNow: 0.1))
            return
        }

        try? FileManager.default.createDirectory(atPath: casRoot, withIntermediateDirectories: true)
        try? FileManager.default.createDirectory(atPath: mountRoot, withIntermediateDirectories: true)

        // F15: Persist effective proxy HTTP metrics port BEFORE mounting so the sandboxed
        // FSKit extension observes CLI `--metrics-port` (including 0 = disabled) immediately on mount.
        let portPath = URL(fileURLWithPath: casRoot).appendingPathComponent("proxy_metrics_port")
        try? "\(metricsPort)\n".write(to: portPath, atomically: true, encoding: .utf8)

        // Mount bazelfs via FSKit V3 unless held, then mount it again when it is lost.
        let supervisor: MountSupervisor
        do {
            supervisor = try MountSupervisor.start(
                casRoot: casRoot, mountPoint: mountRoot,
                mount: { [casRoot, mountRoot] in mountBazelFS(casRoot: casRoot, mountRoot: mountRoot) },
                unmount: { [mountRoot] force in try unmountForRemount(mountRoot: mountRoot, force: force) })
        } catch MountError.failed(let mountErr) {
            fputs("bazel.fskit.app: \(mountErr)\n", stderr)
            exit(1)
        } catch {
            fputs("bazel.fskit.app: \(error)\n", stderr)
            exit(1)
        }

        let reapiBanner = experimentalLocalReapi ? ", experimental local REAPI v2 cache ENABLED" : ""
        fputs("bazel.fskit.app: serving ROS on 127.0.0.1:\(listenPort) -> 127.0.0.1:\(upstreamPort)\(reapiBanner), Prometheus on http://127.0.0.1:\(metricsPort)/metrics (mnt=\(mountRoot))\n", stderr)
        // Prevent macOS App Nap / Darwin background throttling (PRI=20T) from starving ROS gRPC
        // and XNU negative-dentry bust syscalls when running as a windowless LSUIElement daemon.
        let activity = ProcessInfo.processInfo.beginActivity(
            options: [.userInitiatedAllowingIdleSystemSleep, .latencyCritical],
            reason: "Serve Bazel ROS gRPC and FSKit VFS coherency"
        )
        let enableMenuBar = env["BAZELFS_NO_MENUBAR"] != "1"
        if enableAutoUpdate || enableMenuBar {
            Thread.detachNewThread {
                let rc = bazelfs_run_ros_proxy_ex(listenPort, upstreamPort, mountRoot, casRoot, metricsPort, extMetricsPort, experimentalLocalReapi)
                exit(rc)
            }
            withExtendedLifetime(activity) {
                MainActor.assumeIsolated {
                    runBackgroundAppLoop(
                        mountRoot: mountRoot,
                        casRoot: casRoot,
                        extMetricsPort: extMetricsPort,
                        listenPort: listenPort,
                        metricsPort: metricsPort,
                        enableAutoUpdate: enableAutoUpdate,
                        enableMenuBar: enableMenuBar,
                        experimentalLocalReapi: experimentalLocalReapi,
                        supervisor: supervisor
                    )
                }
            }
        } else {
            withExtendedLifetime(activity) {
                let rc = bazelfs_run_ros_proxy_ex(listenPort, upstreamPort, mountRoot, casRoot, metricsPort, extMetricsPort, experimentalLocalReapi)
                exit(rc)
            }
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
        enableMenuBar: Bool,
        experimentalLocalReapi: Bool,
        supervisor: MountSupervisor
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
                                metricsPort: metricsPort, extMetricsPort: extMetricsPort, updater: controller,
                                experimentalLocalReapi: experimentalLocalReapi, supervisor: supervisor)
            : nil
        withExtendedLifetime((delegate, controller, menuBar)) {
            app.run()
        }
    }

    /// Lists processes currently holding open files or working directories on `mountRoot`.
    /// Uses `lsof -F pc +f -- <mountRoot>` which queries the mount table directly without traversing the volume.
    fileprivate static func blockingProcesses(mountRoot: String) -> [RemountBlocker] {
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/usr/sbin/lsof")
        p.arguments = ["-F", "pc", "+f", "--", mountRoot]
        let outPipe = Pipe()
        p.standardOutput = outPipe
        p.standardError = FileHandle.nullDevice
        do {
            try p.run()
        } catch {
            return []
        }
        let out = String(data: outPipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8) ?? ""
        p.waitUntilExit()

        var byPid: [Int: String] = [:]
        var currentPid: Int?
        for line in out.split(whereSeparator: \.isNewline) {
            guard let first = line.first else { continue }
            let rest = String(line.dropFirst())
            if first == "p", let pid = Int(rest) {
                currentPid = pid
            } else if first == "c", let pid = currentPid, !rest.isEmpty {
                byPid[pid] = rest
            }
        }
        return byPid
            .map { RemountBlocker(pid: $0.key, command: $0.value) }
            .sorted {
                let lhs = $0.command.lowercased()
                let rhs = $1.command.lowercased()
                return lhs == rhs ? $0.pid < $1.pid : lhs < rhs
            }
    }

    /// Unmounts `mountRoot`. When `force` is true, runs `umount -f` with a `diskutil unmount force` fallback.
    /// Returns `nil` on success, or an error description on failure.
    fileprivate static func unmountBazelFS(mountRoot: String, force: Bool) -> String? {
        func runTool(_ path: String, _ args: [String]) -> (Int32, String) {
            let p = Process()
            p.executableURL = URL(fileURLWithPath: path)
            p.arguments = args
            let pipe = Pipe()
            p.standardOutput = pipe
            p.standardError = pipe
            do {
                try p.run()
            } catch {
                return (-1, "Failed to launch \(path): \(error.localizedDescription)")
            }
            let text = String(data: pipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8)?
                .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            p.waitUntilExit()
            return (p.terminationStatus, text)
        }

        let umountArgs = force ? ["-f", mountRoot] : [mountRoot]
        let (rc, msg) = runTool("/sbin/umount", umountArgs)
        if rc == 0 { return nil }
        if force {
            let (drc, dmsg) = runTool("/usr/sbin/diskutil", ["unmount", "force", mountRoot])
            if drc == 0 { return nil }
            if !dmsg.isEmpty { return dmsg }
        }
        return msg.isEmpty ? "umount exited with status \(rc)" : msg
    }

    private static func unmountForRemount(mountRoot: String, force: Bool) throws {
        guard let unmountErr = unmountBazelFS(mountRoot: mountRoot, force: force) else { return }
        if !force {
            let blockers = blockingProcesses(mountRoot: mountRoot)
            if !blockers.isEmpty || unmountErr.localizedCaseInsensitiveContains("busy") {
                throw RemountError.busy(mountRoot: mountRoot, detail: unmountErr, blockers: blockers)
            }
        }
        throw MountError.failed("Could not unmount \(mountRoot): \(unmountErr).")
    }

    /// Mounts `bazelfs` at `mountRoot` with `-o nobrowse` (retrying without it on error).
    /// Returns `nil` on success, or an error description on failure.
    fileprivate static func mountBazelFS(casRoot: String, mountRoot: String) -> String? {
        let mnt = Process()
        mnt.executableURL = URL(fileURLWithPath: "/sbin/mount")
        mnt.arguments = ["-F", "-t", "bazelfs", "-o", "nobrowse", casRoot, mountRoot]
        do {
            try mnt.run()
            mnt.waitUntilExit()
            if mnt.terminationStatus == 0 {
                return nil
            }
            fputs("bazel.fskit.app: mount -o nobrowse returned rc=\(mnt.terminationStatus), retrying without -o nobrowse\n", stderr)
        } catch {
            return "Failed to launch /sbin/mount: \(error.localizedDescription)"
        }
        let fallback = Process()
        fallback.executableURL = URL(fileURLWithPath: "/sbin/mount")
        fallback.arguments = ["-F", "-t", "bazelfs", casRoot, mountRoot]
        let errPipe = Pipe()
        fallback.standardError = errPipe
        do {
            try fallback.run()
        } catch {
            return "Failed to launch /sbin/mount: \(error.localizedDescription)"
        }
        let errText = String(data: errPipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8)?
            .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        fallback.waitUntilExit()
        if fallback.terminationStatus == 0 {
            return nil
        }
        return errText.isEmpty
            ? "mount -F -t bazelfs failed (rc=\(fallback.terminationStatus))"
            : "mount -F -t bazelfs failed (rc=\(fallback.terminationStatus)): \(errText)"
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

    fileprivate static func sysctlInt32(_ name: String) -> Int32? {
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
        let casDiskCacheHits = UInt64(parseMetricValue(lines, name: "bazelfs_cas_disk_cache_hits_total"))
        let casDiskCacheBytes = parseMetricValue(lines, name: "bazelfs_cas_disk_cache_bytes_total")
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
        if casDiskCacheHits > 0 {
            print("  Disk-cache hits    : \(casDiskCacheHits) blobs (\(fmtBytes(casDiskCacheBytes)) hydrated from --disk_cache without WAN fetch)")
        }
        if stagedBytes > 0 {
            print("  Network avoided    : \(String(format: "%.1f%%", avoidedPct))  (\(fmtBytes(max(0, stagedBytes - casNetBytes))) never downloaded)")
        }
        let localReapiEnabled = parseMetricValue(lines, name: "bazelfs_local_reapi_enabled") > 0
        let localReapiRpcs = UInt64(sumMetric(lines, name: "bazelfs_local_reapi_rpcs_total"))
        let localReapiAcHits = UInt64(parseMetricValue(lines, name: "bazelfs_local_reapi_ac_total", labelMatch: "outcome=\"hit\""))
        let localReapiAcMisses = UInt64(parseMetricValue(lines, name: "bazelfs_local_reapi_ac_total", labelMatch: "outcome=\"miss\""))
        let localReapiBytesIn = parseMetricValue(lines, name: "bazelfs_local_reapi_bytes_total", labelMatch: "direction=\"in\"")
        let localReapiBytesOut = parseMetricValue(lines, name: "bazelfs_local_reapi_bytes_total", labelMatch: "direction=\"out\"")
        if localReapiEnabled {
            print("  Local REAPI v2     : ENABLED (experimental) | rpcs=\(localReapiRpcs), ac_hits=\(localReapiAcHits), ac_misses=\(localReapiAcMisses), in=\(fmtBytes(localReapiBytesIn)), out=\(fmtBytes(localReapiBytesOut))")
        }
        print("  xattr(bazelfs.sha256): \(xattrHits) zero-read digest hits")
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
