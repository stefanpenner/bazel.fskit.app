import Foundation

enum MountProbe: Equatable {
    case mounted, notMounted, unknown
}

struct MountEntry {
    let type: String
    let path: String
}

/// Reads the kernel's mount list. `getfsstat` with `MNT_NOWAIT` opens no file
/// descriptor and does not call into a volume, so a dead volume cannot block it.
struct MountTable {
    let paths: [String]
    let type: String

    init(mountPoint: String, type: String = "bazelfs") {
        self.type = type
        paths = [mountPoint, Self.resolved(mountPoint)]
    }

    /// Nil when the list cannot be read in full.
    static func current() -> [MountEntry]? {
        let count = getfsstat(nil, 0, MNT_NOWAIT)
        guard count >= 0 else { return nil }
        // Room for volumes that appear between the two calls.
        let room = Int(count) + 16
        let buffer = UnsafeMutablePointer<statfs>.allocate(capacity: room)
        defer { buffer.deallocate() }
        let got = getfsstat(buffer, Int32(room * MemoryLayout<statfs>.stride), MNT_NOWAIT)
        guard got >= 0, got < room else { return nil }
        func text<T>(_ field: T) -> String {
            withUnsafeBytes(of: field) { String(decoding: $0.prefix { $0 != 0 }, as: UTF8.self) }
        }
        return UnsafeBufferPointer(start: buffer, count: Int(got)).map { MountEntry(type: text($0.f_fstypename), path: text($0.f_mntonname)) }
    }

    func probe(_ entries: [MountEntry]? = MountTable.current()) -> MountProbe {
        guard let entries else { return .unknown }
        return entries.contains { $0.type == type && paths.contains($0.path) } ? .mounted : .notMounted
    }

    /// The path as the kernel lists it: all symlinks resolved. It reads only links
    /// and parent directories, not the contents of the mount point.
    private static func resolved(_ path: String) -> String {
        var url = URL(fileURLWithPath: path)
        for _ in 0..<32 {
            guard let parent = realpath(url.deletingLastPathComponent().path, nil) else { break }
            defer { free(parent) }
            let directory = URL(fileURLWithPath: String(cString: parent), isDirectory: true)
            url = URL(fileURLWithPath: (String(cString: parent) as NSString).appendingPathComponent(url.lastPathComponent))
            guard let target = try? FileManager.default.destinationOfSymbolicLink(atPath: url.path) else { break }
            url = URL(fileURLWithPath: target, relativeTo: directory)
        }
        // A volume that ignores letter case lists the name as it is on disk.
        let name = url.lastPathComponent
        let parent = url.deletingLastPathComponent()
        guard let names = try? FileManager.default.contentsOfDirectory(atPath: parent.path), !names.contains(name),
              let onDisk = names.first(where: { $0.caseInsensitiveCompare(name) == .orderedSame })
        else { return url.path }
        return parent.appendingPathComponent(onDisk, isDirectory: false).path
    }
}

enum MountError: Error, Sendable {
    case failed(String)
}

/// The host's only way to mount or unmount. It owns the claim and the hold file.
final class MountSupervisor: @unchecked Sendable {
    private let mountPoint: String
    private let holdPath: String
    private let probe: @Sendable () -> MountProbe
    private let mount: @Sendable () -> String?
    private let unmount: @Sendable (_ force: Bool) throws -> Void
    private let now: @Sendable () -> TimeInterval
    private let settle: TimeInterval
    private let log: @Sendable (String) -> Void
    private let lock = NSLock()
    private var policy = MountPolicy()

    private init(casRoot: String, mountPoint: String, probe: (@Sendable () -> MountProbe)?,
                 mount: @escaping @Sendable () -> String?,
                 unmount: @escaping @Sendable (Bool) throws -> Void,
                 now: @escaping @Sendable () -> TimeInterval, settle: TimeInterval,
                 log: @escaping @Sendable (String) -> Void) {
        self.mountPoint = mountPoint
        holdPath = (casRoot as NSString).appendingPathComponent(MountPolicy.holdFileName)
        let table = MountTable(mountPoint: mountPoint)
        self.probe = probe ?? { table.probe() }
        self.mount = mount
        self.unmount = unmount
        self.now = now
        self.settle = settle
        self.log = log
    }

    /// Mounts unless held, then watches the volume for the life of the process.
    /// Throws when the first mount fails.
    static func start(casRoot: String, mountPoint: String,
                      probe: (@Sendable () -> MountProbe)? = nil,
                      mount: @escaping @Sendable () -> String?,
                      unmount: @escaping @Sendable (Bool) throws -> Void,
                      now: @escaping @Sendable () -> TimeInterval = { ProcessInfo.processInfo.systemUptime },
                      interval: TimeInterval = MountPolicy.firstDelay,
                      settle: TimeInterval = 0.6,
                      log: @escaping @Sendable (String) -> Void = { fputs("bazel.fskit.app: \($0)\n", stderr) }) throws -> MountSupervisor {
        let s = MountSupervisor(casRoot: casRoot, mountPoint: mountPoint, probe: probe,
                                mount: mount, unmount: unmount, now: now, settle: settle, log: log)
        if let error = s.tick(announce: false) { throw MountError.failed(error) }
        Thread.detachNewThread {
            while true {
                Thread.sleep(forTimeInterval: interval)
                // This thread has no run loop. The pool closes the pipes of each mount.
                autoreleasepool {
                    if let error = s.tick(announce: true) { s.log(error) }
                }
            }
        }
        return s
    }

    /// Takes the claim for a remount that the user asked for, which ends a hold.
    /// Nil when a mount is already in flight. The caller must run the result once.
    func beginRemount(force: Bool) -> (@Sendable () throws -> Void)? {
        guard with({ $0.claim() }) else { return nil }
        try? FileManager.default.removeItem(atPath: holdPath)
        return { [self] in try autoreleasepool {
            var ok = false
            defer { with { $0.finish(ok: ok, now: now()) } }
            switch probe() {
            case .unknown:
                throw MountError.failed("Could not read the mount table. Nothing was changed.")
            case .mounted:
                try unmount(force)
                // Give fskitd a brief beat to retire the prior extension instance.
                Thread.sleep(forTimeInterval: settle)
            case .notMounted:
                break
            }
            if let error = mount() { throw MountError.failed(error) }
            ok = true
        } }
    }

    /// One look at the volume. Returns the error of a failed mount attempt.
    private func tick(announce: Bool) -> String? {
        guard with({ $0.claim() }) else { return nil }
        let state = probe()
        let held = FileManager.default.fileExists(atPath: holdPath)
        let time = now()
        guard with({ $0.keepForRemount(state, held: held, now: time) }) else { return nil }
        if announce {
            log("\(mountPoint) is not mounted, mounting again (create \(holdPath) to stop this)")
        }
        let error = mount()
        with { $0.finish(ok: error == nil, now: now()) }
        if announce && error == nil { log("mounted \(mountPoint) again") }
        return error
    }

    private func with<T>(_ body: (inout MountPolicy) -> T) -> T {
        lock.lock()
        defer { lock.unlock() }
        return body(&policy)
    }
}
