import Foundation
import FSKit
import OSLog

private let devfsLog = Logger(subsystem: "app.fskit.bazel", category: "volume")

/// Ref-counted owner of the Rust `DevFsHandle` so `DevFSItem.deinit` can always safely call
/// `devfs_release_owner` even after `DevFSVolume` begins teardown (M1/E4, zero retain cycle).
@available(macOS 27.0, *)
private final class HandleBox: @unchecked Sendable {
    let handle: OpaquePointer
    init(_ handle: OpaquePointer) { self.handle = handle }
    deinit {
        devfs_set_revoke_hook(handle, nil, nil)
        devfs_close(handle)
    }
}

/// FSKit V3 item wrapper mapping directly to a monotonic `devfs::tcb::core::InodeId`.
/// When `ownerBox` is non-nil, owns exactly one Rust `kernel_owners` reservation released on `deinit` (M1/E2-E4).
@available(macOS 27.0, *)
public final class DevFSItem: FSItem, @unchecked Sendable {
    public let ino: UInt64
    private let ownerBox: HandleBox?

    fileprivate init(ino: UInt64, ownerBox: HandleBox?) {
        self.ino = ino
        self.ownerBox = ownerBox
        super.init()
    }

    deinit {
        if let box = ownerBox {
            devfs_release_owner(box.handle, ino)
        }
    }
}

/// Lock-striped shard for live `DevFSItem` wrappers (16 shards eliminate global lock contention at 1M+ inodes).
@available(macOS 27.0, *)
private final class ItemShard: @unchecked Sendable {
    let lock = NSLock()
    var map: [UInt64: DevFSItem] = [:]
}

/// Sharded per-inode FIFO gate for async remote hydration (D20/D21/D22/D26).
/// Entries exist ONLY while an inode has an active async hydration op — zero permanent per-inode memory.
@available(macOS 27.0, *)
private final class AsyncInodeShard: @unchecked Sendable {
    let lock = NSLock()
    var inFlight: [UInt64: [() -> Void]] = [:]
}

/// Native macOS 27.0 FSKit V3 Volume adapter over the exact same verified Rust `src/tcb/`.
/// Implements:
/// - `FSVolume.Handler` (core VFS operations)
/// - `FSVolume.ReadWriteHandler` (lazy CAS reads + CoW writes)
/// - `FSVolume.DataCacheHandler` (grants kernel UBC `.readCache` / `.writeBack` coherency)
/// - `FSVolume.XattrHandler` (native `devfs.sha256` xattr for Bazel `--unix_digest_hash_attribute_name`, zero AppleDouble!)
@available(macOS 27.0, *)
public final class DevFSVolume: FSVolume,
    FSVolume.Handler,
    FSVolume.ReadWriteHandler,
    FSVolume.DataCacheHandler,
    FSVolume.XattrHandler,
    @unchecked Sendable
{
    private let handleBox: HandleBox
    public var handle: OpaquePointer { handleBox.handle }
    public let rosPort: UInt16
    private let itemShards: [ItemShard] = (0..<16).map { _ in ItemShard() }
    private let asyncShards: [AsyncInodeShard] = (0..<16).map { _ in AsyncInodeShard() }
    private let hydrationSem = DispatchSemaphore(value: 16)
    private let remoteReadQueue = DispatchQueue(
        label: "app.fskit.bazel.remote-read",
        qos: .userInitiated,
        attributes: .concurrent
    )

    public struct RosConfig {
        public var mountRoot: String = ""
        public var rosPort: UInt16 = 8980
        public var remoteCache: String = ""
        public var headerKey: String = ""
        public var headerVal: String = ""
        public var tlsCaPath: String = "/etc/ssl/cert.pem"
        public init() {}
    }

    public init(volumeID: FSVolume.Identifier, volumeName: FSFileName, casRoot: String, ros: RosConfig) throws {
        var boundPort: UInt16 = 0
        guard let h = devfs_open_with_ros(
            casRoot,
            ros.mountRoot,
            ros.rosPort,
            ros.remoteCache,
            ros.headerKey,
            ros.headerVal,
            ros.tlsCaPath,
            getuid(),
            getgid(),
            &boundPort
        ) else {
            throw Self.posixError(EIO)
        }
        self.handleBox = HandleBox(h)
        self.rosPort = boundPort
        super.init(volumeID: volumeID, volumeName: volumeName)
        let rawSelf = Unmanaged.passUnretained(self).toOpaque()
        devfs_set_revoke_hook(h, { ctx, replacedIno in
            guard let ctx else { return }
            let vol = Unmanaged<DevFSVolume>.fromOpaque(ctx).takeUnretainedValue()
            vol.revokeReplacedFile(ino: replacedIno)
        }, rawSelf)
    }

    deinit {
        devfs_set_revoke_hook(handle, nil, nil)
    }

    @inline(__always)
    private func shard(for ino: UInt64) -> ItemShard {
        itemShards[Int(ino & 15)]
    }

    @inline(__always)
    private func asyncShard(for ino: UInt64) -> AsyncInodeShard {
        asyncShards[Int(ino & 15)]
    }

    /// Executes `trySync` synchronously on the caller's XPC thread unless an async hydration op is
    /// already in flight for `ino` (FIFO ordering) or `trySync` returns `EAGAIN` (needs remote/lock
    /// hydration). Dispatches `asyncWork` onto `remoteReadQueue` bounded by `hydrationSem` (16 permits).
    private func runLocalOrHydrate(
        ino: UInt64,
        trySync: () -> Bool,
        asyncWork: @escaping () -> Void
    ) {
        let s = asyncShard(for: ino)
        s.lock.lock()
        if s.inFlight[ino] != nil {
            s.inFlight[ino]!.append(asyncWork)
            s.lock.unlock()
            return
        }
        s.lock.unlock()

        if trySync() {
            return
        }

        s.lock.lock()
        if s.inFlight[ino] != nil {
            s.inFlight[ino]!.append(asyncWork)
            s.lock.unlock()
            return
        }
        s.inFlight[ino] = []
        s.lock.unlock()

        remoteReadQueue.async { [self] in
            self.drainAsyncQueue(for: ino, firstWork: asyncWork)
        }
    }

    private func drainAsyncQueue(for ino: UInt64, firstWork: @escaping () -> Void) {
        var next: (() -> Void)? = firstWork
        while let work = next {
            hydrationSem.wait()
            work()
            hydrationSem.signal()
            let s = asyncShard(for: ino)
            s.lock.lock()
            if var queue = s.inFlight[ino], !queue.isEmpty {
                next = queue.removeFirst()
                s.inFlight[ino] = queue
            } else {
                s.inFlight.removeValue(forKey: ino)
                next = nil
            }
            s.lock.unlock()
        }
    }

    private func cachedItem(for ino: UInt64) -> DevFSItem? {
        let s = shard(for: ino)
        s.lock.lock()
        defer { s.lock.unlock() }
        return s.map[ino]
    }

    private func revokeReplacedFile(ino replacedIno: UInt64) {
        // FSKit V3 `setCacheState` revokes stale regular-file page caches on out-of-band ROS replacement.
        if replacedIno != 0, let oldItem = cachedItem(for: replacedIno) {
            if let err = self.setCacheState(
                for: oldItem,
                cacheMode: .none,
                coherencyType: .noCache,
                action: .revoke
            ) {
                devfs_record_revoke_error(handle)
                devfsLog.warning("setCacheState(.revoke) on replaced ino=\(replacedIno) failed: \(err.localizedDescription, privacy: .public)")
            }
        }
    }

    /// Runs `publish` while holding the inode's shard lock so `reclaimItem`'s `tryReclaim(_:)`
    /// cannot concurrently race item lookup/creation and return a deallocated `FSItem` (C1).
    /// When `ownsReservation` is true (M1/E2-E3), adopts the +1 Rust reservation into a newly created
    /// `DevFSItem`, or releases the redundant reservation after unlocking when reusing an existing wrapper.
    private func withPublishedItem(for ino: UInt64, ownsReservation: Bool, _ publish: (DevFSItem) -> Void) {
        let s = shard(for: ino)
        var releaseRedundant = false
        s.lock.lock()
        let found: DevFSItem
        if let existing = s.map[ino] {
            found = existing
            releaseRedundant = ownsReservation
        } else {
            let created = DevFSItem(ino: ino, ownerBox: ownsReservation ? handleBox : nil)
            s.map[ino] = created
            found = created
        }
        publish(found)
        s.lock.unlock()
        if releaseRedundant {
            devfs_release_owner(handle, ino)
        }
    }

    private static func posixError(_ code: Int32) -> NSError {
        NSError(domain: NSPOSIXErrorDomain, code: Int(code), userInfo: nil)
    }

    private static func toFSItemType(_ ftype: UInt32) -> FSItem.ItemType {
        switch ftype {
        case 2: return .directory
        case 3: return .symlink
        default: return .file
        }
    }

    private static func toFSAttributes(_ a: DevFsAttr) -> FSItem.Attributes {
        let attrs = FSItem.Attributes()
        attrs.fileID = FSItem.Identifier(a.ino)
        attrs.parentID = FSItem.Identifier(a.parent_ino)
        attrs.type = toFSItemType(a.ftype)
        attrs.mode = a.mode
        attrs.linkCount = a.nlink
        attrs.uid = a.uid
        attrs.gid = a.gid
        attrs.flags = 0
        attrs.size = a.size
        attrs.allocSize = (a.size + 4095) & ~4095
        let ct = timespec(tv_sec: Int(a.ctime_sec), tv_nsec: Int(a.ctime_nsec))
        attrs.accessTime = timespec(tv_sec: Int(a.atime_sec), tv_nsec: Int(a.atime_nsec))
        attrs.modifyTime = timespec(tv_sec: Int(a.mtime_sec), tv_nsec: Int(a.mtime_nsec))
        attrs.changeTime = ct
        attrs.birthTime = ct
        attrs.addedTime = ct
        attrs.backupTime = timespec(tv_sec: 0, tv_nsec: 0)
        return attrs
    }

    // MARK: - FSVolume.PathConfOperations

    public var maximumLinkCount: Int { 1 } // B29: hardlinks unsupported
    public var maximumNameLength: Int { 255 }
    public var restrictsOwnershipChanges: Bool { true }
    public var truncatesLongNames: Bool { false }
    public var maximumXattrSize: Int { 64 }
    public var maximumFileSize: UInt64 { 16 * 1024 * 1024 * 1024 }

    // MARK: - FSVolume.Handler Capabilities & Stats

    public var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
        let caps = FSVolume.SupportedCapabilities()
        caps.supportsSymbolicLinks = true
        caps.supportsHardLinks = false
        caps.supportsFastStatFS = false
        caps.supportsHiddenFiles = true
        caps.supports64BitObjectIDs = true
        caps.supports2TBFiles = true
        caps.caseFormat = .sensitive
        return caps
    }

    public var volumeStatistics: FSStatFSResult {
        let s = FSStatFSResult(fileSystemTypeName: "bazelfs")
        let cap: UInt64 = 64 * 1024 * 1024 * 1024
        s.blockSize = 4096
        s.ioSize = 65536
        s.totalBytes = cap
        s.availableBytes = cap
        s.freeBytes = cap
        s.usedBytes = 0
        s.totalBlocks = cap / 4096
        s.availableBlocks = cap / 4096
        s.freeBlocks = cap / 4096
        s.usedBlocks = 0
        s.totalFiles = 1_000_000
        s.freeFiles = 999_000
        return s
    }

    // MARK: - FSVolume.Handler Lifecycle

    public func activateVolume(
        options: FSTaskOptions,
        replyHandler reply: @escaping (FSActivateResult?, (any Error)?) -> Void
    ) {
        let rootIno = devfs_root_ino(handle)
        withPublishedItem(for: rootIno, ownsReservation: false) { root in
            reply(FSActivateResult(rootItem: root), nil)
        }
    }

    public func deactivateVolume(
        options: FSDeactivateOptions,
        replyHandler reply: @escaping ((any Error)?) -> Void
    ) {
        reply(nil)
    }

    public func mount(
        options: FSTaskOptions,
        replyHandler reply: @escaping ((any Error)?) -> Void
    ) {
        reply(nil)
    }

    public func unmount(replyHandler reply: @escaping () -> Void) {
        reply()
    }

    public func synchronize(
        flags: FSSyncFlags,
        replyHandler reply: @escaping ((any Error)?) -> Void
    ) {
        reply(nil)
    }

    public func reclaimItem(
        _ item: FSItem,
        replyHandler reply: @escaping ((any Error)?) -> Void
    ) {
        // C1: Coordinate kernel & userspace lookup counts via Apple's required `FSItem.tryReclaim(_:)`
        // under the same shard lock used to publish items, removing only on identity match (`===`).
        if let di = item as? DevFSItem, di.ino != devfs_root_ino(handle) {
            let s = shard(for: di.ino)
            s.lock.lock()
            _ = di.tryReclaim {
                if s.map[di.ino] === di {
                    s.map.removeValue(forKey: di.ino)
                }
            }
            s.lock.unlock()
        }
        reply(nil)
    }

    // MARK: - FSVolume.Handler Namespace & Metadata

    public func lookupItem(
        named name: FSFileName,
        in directory: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSLookupItemResult?, (any Error)?) -> Void
    ) {
        guard let dir = directory as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var attr = DevFsAttr()
        let rc = name.data.withUnsafeBytes { raw -> Int32 in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
            return devfs_lookup(handle, dir.ino, base, raw.count, &attr)
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        let fsAttrs = Self.toFSAttributes(attr)
        withPublishedItem(for: attr.ino, ownsReservation: true) { found in
            reply(FSLookupItemResult(foundItem: found, itemName: name, itemAttributes: fsAttrs), nil)
        }
    }

    public func getAttributes(
        _ desiredAttributes: FSItem.GetAttributesRequest,
        of item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSGetAttributesResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var attr = DevFsAttr()
        let rc = devfs_getattr(handle, di.ino, &attr)
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        reply(FSGetAttributesResult(attributes: Self.toFSAttributes(attr)), nil)
    }

    public func setAttributes(
        _ newAttributes: FSItem.SetAttributesRequest,
        on item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSSetAttributesResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let setMode = newAttributes.isValid(.mode)
        let modeVal = setMode ? newAttributes.mode : 0
        let setSize = newAttributes.isValid(.size)
        let sizeVal = setSize ? newAttributes.size : 0
        let setMtime = newAttributes.isValid(.modifyTime)
        let mtimeSec = setMtime ? UInt32(max(0, newAttributes.modifyTime.tv_sec)) : 0
        let mtimeNsec = setMtime ? UInt32(max(0, newAttributes.modifyTime.tv_nsec)) : 0
        runLocalOrHydrate(
            ino: di.ino,
            trySync: {
                var attr = DevFsAttr()
                let rc = devfs_setattr(
                    handle, di.ino,
                    setMode, modeVal,
                    setSize, sizeVal,
                    setMtime, mtimeSec, mtimeNsec,
                    true, &attr
                )
                if rc == EAGAIN { return false }
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(FSSetAttributesResult(attributes: Self.toFSAttributes(attr), freeSpace: .noUpdate), nil)
                }
                return true
            },
            asyncWork: { [self, di] in
                var attr = DevFsAttr()
                let rc = devfs_setattr(
                    self.handle, di.ino,
                    setMode, modeVal,
                    setSize, sizeVal,
                    setMtime, mtimeSec, mtimeNsec,
                    false, &attr
                )
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(FSSetAttributesResult(attributes: Self.toFSAttributes(attr), freeSpace: .noUpdate), nil)
                }
            }
        )
    }

    public func createItem(
        named name: FSFileName,
        type: FSItem.ItemType,
        in directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest,
        context: FSContext,
        replyHandler reply: @escaping (FSCreateItemResult?, (any Error)?) -> Void
    ) {
        guard let dir = directory as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let mode = newAttributes.isValid(.mode) ? newAttributes.mode : (type == .directory ? 0o755 : 0o644)
        var attr = DevFsAttr()
        var dirAttr = DevFsAttr()
        let rc = name.data.withUnsafeBytes { raw -> Int32 in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
            switch type {
            case .directory:
                return devfs_mkdir(handle, dir.ino, base, raw.count, mode, &attr, &dirAttr)
            case .file:
                return devfs_create(handle, dir.ino, base, raw.count, mode, &attr, &dirAttr)
            default:
                return ENOTSUP
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        let childAttrs = Self.toFSAttributes(attr)
        let parentAttrs = Self.toFSAttributes(dirAttr)
        withPublishedItem(for: attr.ino, ownsReservation: true) { newItem in
            reply(
                FSCreateItemResult(
                    newItem: newItem,
                    newItemName: name,
                    newItemAttributes: childAttrs,
                    directoryAttributes: parentAttrs,
                    freeSpace: .noUpdate
                ),
                nil
            )
        }
    }

    public func createSymbolicLink(
        named name: FSFileName,
        in directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest,
        linkContents contents: FSFileName,
        context: FSContext,
        replyHandler reply: @escaping (FSCreateSymlinkResult?, (any Error)?) -> Void
    ) {
        guard let dir = directory as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var attr = DevFsAttr()
        var dirAttr = DevFsAttr()
        let rc = name.data.withUnsafeBytes { nRaw -> Int32 in
            contents.data.withUnsafeBytes { tRaw -> Int32 in
                guard let nb = nRaw.bindMemory(to: UInt8.self).baseAddress,
                      let tb = tRaw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
                return devfs_symlink(handle, dir.ino, nb, nRaw.count, tb, tRaw.count, &attr, &dirAttr)
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        let symAttrs = Self.toFSAttributes(attr)
        let parentAttrs = Self.toFSAttributes(dirAttr)
        withPublishedItem(for: attr.ino, ownsReservation: true) { sym in
            reply(
                FSCreateSymlinkResult(
                    newItem: sym,
                    newItemName: name,
                    newItemAttributes: symAttrs,
                    directoryAttributes: parentAttrs,
                    freeSpace: .noUpdate
                ),
                nil
            )
        }
    }

    public func createLink(
        to item: FSItem,
        named name: FSFileName,
        in directory: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSCreateLinkResult?, (any Error)?) -> Void
    ) {
        reply(nil, Self.posixError(ENOTSUP)) // B29: hardlinks explicitly unsupported
    }

    public func readSymbolicLink(
        _ item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSReadSymlinkResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var outLen = 0
        var attr = DevFsAttr()
        let (rc, targetData) = withUnsafeTemporaryAllocation(of: UInt8.self, capacity: 4096) { buf -> (Int32, Data) in
            let code = devfs_readlink(handle, di.ino, buf.baseAddress, buf.count, &outLen, &attr)
            if code != 0 { return (code, Data()) }
            return (0, Data(bytes: buf.baseAddress!, count: outLen))
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        let target = FSFileName(data: targetData)
        reply(FSReadSymlinkResult(contents: target, symlinkAttributes: Self.toFSAttributes(attr)), nil)
    }

    public func removeItem(
        _ item: FSItem,
        named name: FSFileName,
        from directory: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSRemoveItemResult?, (any Error)?) -> Void
    ) {
        guard let dir = directory as? DevFSItem, let target = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var targetAttr = DevFsAttr()
        var dirAttr = DevFsAttr()
        let rc = name.data.withUnsafeBytes { raw -> Int32 in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
            return devfs_remove_expected(handle, dir.ino, base, raw.count, target.ino, &targetAttr, &dirAttr)
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        reply(
            FSRemoveItemResult(
                itemAttributes: Self.toFSAttributes(targetAttr),
                directoryAttributes: Self.toFSAttributes(dirAttr),
                freeSpace: .noUpdate
            ),
            nil
        )
    }

    public func renameItem(
        _ item: FSItem,
        inDirectory sourceDirectory: FSItem,
        named sourceName: FSFileName,
        to destinationName: FSFileName,
        inDirectory destinationDirectory: FSItem,
        overItem: FSItem?,
        context: FSContext,
        replyHandler reply: @escaping (FSRenameItemResult?, (any Error)?) -> Void
    ) {
        guard let sDir = sourceDirectory as? DevFSItem,
              let dDir = destinationDirectory as? DevFSItem,
              let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let hasExpectedDst: Bool
        let expectedDst: UInt64
        if let ov = overItem {
            guard let ovItem = ov as? DevFSItem else {
                reply(nil, Self.posixError(EINVAL))
                return
            }
            hasExpectedDst = true
            expectedDst = ovItem.ino
        } else {
            hasExpectedDst = false
            expectedDst = 0
        }
        var itemAttr = DevFsAttr()
        var sAttr = DevFsAttr()
        var dAttr = DevFsAttr()
        var hasReplaced = false
        var replacedAttr = DevFsAttr()
        let rc = sourceName.data.withUnsafeBytes { sRaw -> Int32 in
            destinationName.data.withUnsafeBytes { dRaw -> Int32 in
                guard let sb = sRaw.bindMemory(to: UInt8.self).baseAddress,
                      let db = dRaw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
                return devfs_rename_expected(
                    handle,
                    sDir.ino, sb, sRaw.count, di.ino,
                    dDir.ino, db, dRaw.count, hasExpectedDst, expectedDst,
                    &itemAttr, &sAttr, &dAttr, &hasReplaced, &replacedAttr
                )
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        reply(
            FSRenameItemResult(
                newName: destinationName,
                renamedItemAttributes: Self.toFSAttributes(itemAttr),
                sourceDirectoryAttributes: Self.toFSAttributes(sAttr),
                destinationDirectoryAttributes: Self.toFSAttributes(dAttr),
                overItemAttributes: hasReplaced ? Self.toFSAttributes(replacedAttr) : nil,
                freeSpace: .noUpdate
            ),
            nil
        )
    }

    /// Shared multi-batch directory enumeration driver (D5/D6/D7/E34):
    /// reports live `dir.rev` verifier and halts before mixing two directory revisions into one reply.
    private func driveEnumeration<Entry>(
        startingAt startCookie: UInt64,
        entryType: Entry.Type,
        fetchBatch: (UInt64, UnsafeMutablePointer<Entry>, Int, inout Int, inout Bool, inout UInt64) -> Int32,
        packOne: (inout Entry) -> (fits: Bool, nextCookie: UInt64),
        reply: @escaping (FSEnumerateDirectoryResult?, (any Error)?) -> Void
    ) {
        var curCookie = startCookie
        var firstVerifier: UInt64 = 0
        var lastError: Int32 = 0
        withUnsafeTemporaryAllocation(of: entryType, capacity: 64) { rawEntries in
            guard let base = rawEntries.baseAddress else { lastError = EINVAL; return }
            while true {
                var count = 0
                var eof = false
                var batchVerifier: UInt64 = 1
                let rc = fetchBatch(curCookie, base, rawEntries.count, &count, &eof, &batchVerifier)
                if rc != 0 { lastError = rc; return }
                if firstVerifier == 0 {
                    firstVerifier = batchVerifier
                } else if batchVerifier != firstVerifier {
                    break
                }
                if count == 0 { break }
                var filled = false
                for i in 0..<count {
                    var e = rawEntries[i]
                    let (fits, nextCookie) = packOne(&e)
                    if !fits { filled = true; break }
                    curCookie = nextCookie
                }
                if filled || eof { break }
            }
        }
        if lastError != 0 {
            reply(nil, Self.posixError(lastError))
            return
        }
        reply(FSEnumerateDirectoryResult(verifier: firstVerifier == 0 ? 1 : firstVerifier), nil)
    }

    public func enumerateDirectory(
        _ directory: FSItem,
        startingAt cookie: FSDirectoryCookie,
        verifier: FSDirectoryVerifier,
        attributes: FSItem.GetAttributesRequest?,
        packer: FSDirectoryEntryPacker,
        context: FSContext,
        replyHandler reply: @escaping (FSEnumerateDirectoryResult?, (any Error)?) -> Void
    ) {
        guard let dir = directory as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        if attributes == nil {
            // D5/D6/D7: Names-only fast path omits 14-field Attr copies and emits `.`/`..` per FSVolume.h:1009-1017.
            driveEnumeration(
                startingAt: cookie.rawValue,
                entryType: DevFsNameEntry.self,
                fetchBatch: { cur, base, cap, count, eof, ver in
                    devfs_readdir_names(handle, dir.ino, cur, true, base, cap, &count, &eof, &ver)
                },
                packOne: { e in
                    let nameData = withUnsafeBytes(of: &e.name) { Data($0.prefix(Int(e.name_len))) }
                    let fits = packer.packEntry(
                        name: FSFileName(data: nameData),
                        itemType: Self.toFSItemType(e.ftype),
                        itemID: FSItem.Identifier(e.ino),
                        nextCookie: FSDirectoryCookie(e.cookie),
                        attributes: nil
                    )
                    return (fits, e.cookie)
                },
                reply: reply
            )
            return
        }
        // Attributes requested: omit `.`/`..` per FSVolume.h:1009-1017, returning full attrs + live dir.rev verifier (E34).
        driveEnumeration(
            startingAt: cookie.rawValue,
            entryType: DevFsDirEntry.self,
            fetchBatch: { cur, base, cap, count, eof, ver in
                devfs_readdir(handle, dir.ino, cur, base, cap, &count, &eof, &ver)
            },
            packOne: { e in
                let nameData = withUnsafeBytes(of: &e.name) { Data($0.prefix(Int(e.name_len))) }
                let fits = packer.packEntry(
                    name: FSFileName(data: nameData),
                    itemType: Self.toFSItemType(e.attr.ftype),
                    itemID: FSItem.Identifier(e.attr.ino),
                    nextCookie: FSDirectoryCookie(e.cookie),
                    attributes: Self.toFSAttributes(e.attr)
                )
                return (fits, e.cookie)
            },
            reply: reply
        )
    }

    // MARK: - FSVolume.ReadWriteHandler

    public func read(
        from item: FSItem,
        at offset: off_t,
        length: Int,
        into buffer: FSMutableFileDataBuffer,
        replyHandler reply: @escaping (FSReadFileResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem, offset >= 0, length >= 0 else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let uOffset = UInt64(offset)
        runLocalOrHydrate(
            ino: di.ino,
            trySync: {
                var actuallyRead = 0
                var attr = DevFsAttr()
                let rc: Int32 = buffer.withUnsafeMutableBytes { raw in
                    let cap = min(length, raw.count)
                    let ptr = raw.bindMemory(to: UInt8.self).baseAddress
                    return devfs_read(handle, di.ino, uOffset, ptr, cap, true, &actuallyRead, &attr)
                }
                if rc == EAGAIN { return false }
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(FSReadFileResult(bytesRead: actuallyRead, itemAttributes: Self.toFSAttributes(attr)), nil)
                }
                return true
            },
            asyncWork: { [self, di, buffer] in
                var actuallyRead = 0
                var attr = DevFsAttr()
                let rc: Int32 = buffer.withUnsafeMutableBytes { raw in
                    let cap = min(length, raw.count)
                    let ptr = raw.bindMemory(to: UInt8.self).baseAddress
                    return devfs_read(self.handle, di.ino, uOffset, ptr, cap, false, &actuallyRead, &attr)
                }
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(FSReadFileResult(bytesRead: actuallyRead, itemAttributes: Self.toFSAttributes(attr)), nil)
                }
            }
        )
    }

    public func write(
        contents: Data,
        to item: FSItem,
        at offset: off_t,
        replyHandler reply: @escaping (FSWriteFileResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem, offset >= 0 else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let uOffset = UInt64(offset)
        runLocalOrHydrate(
            ino: di.ino,
            trySync: {
                var written = 0
                var attr = DevFsAttr()
                let rc: Int32 = contents.withUnsafeBytes { raw in
                    let ptr = raw.bindMemory(to: UInt8.self).baseAddress
                    return devfs_write(handle, di.ino, uOffset, ptr, raw.count, true, &written, &attr)
                }
                if rc == EAGAIN { return false }
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(
                        FSWriteFileResult(
                            bytesWritten: written,
                            itemAttributes: Self.toFSAttributes(attr),
                            freeSpace: .noUpdate
                        ),
                        nil
                    )
                }
                return true
            },
            asyncWork: { [self, di, contents] in
                var written = 0
                var attr = DevFsAttr()
                let rc: Int32 = contents.withUnsafeBytes { raw in
                    let ptr = raw.bindMemory(to: UInt8.self).baseAddress
                    return devfs_write(self.handle, di.ino, uOffset, ptr, raw.count, false, &written, &attr)
                }
                if rc != 0 {
                    reply(nil, Self.posixError(rc))
                } else {
                    reply(
                        FSWriteFileResult(
                            bytesWritten: written,
                            itemAttributes: Self.toFSAttributes(attr),
                            freeSpace: .noUpdate
                        ),
                        nil
                    )
                }
            }
        )
    }

    // MARK: - FSVolume.DataCacheHandler (Negotiated Kernel Page Cache!)

    public func negotiateCoherency(for cacheMode: FSVolume.DataCacheMode) -> FSVolume.KernelCacheCoherencyType {
        switch cacheMode {
        case .readWriteWithCache: return .writeBack
        case .readWithCache: return .readCache
        default: return .noCache
        }
    }

    public func readDigestXattr(for ino: UInt64) -> Data? {
        var digest = [UInt8](repeating: 0, count: 32)
        if devfs_get_digest_xattr(handle, ino, &digest) == 0 {
            return Data(digest)
        }
        return nil
    }

    public func open(
        _ item: FSItem,
        modes: FSVolume.OpenModes,
        cacheMode: FSVolume.DataCacheMode,
        context: FSContext,
        replyHandler reply: @escaping (FSOpenItemResult?, (any Error)?) -> Void
    ) {
        reply(FSOpenItemResult(grantedCoherency: negotiateCoherency(for: cacheMode)), nil)
    }

    public func upgrade(
        _ item: FSItem,
        cacheMode: FSVolume.DataCacheMode,
        context: FSContext,
        replyHandler reply: @escaping (FSUpgradeItemResult?, (any Error)?) -> Void
    ) {
        reply(FSUpgradeItemResult(grantedCoherency: negotiateCoherency(for: cacheMode)), nil)
    }

    public func close(
        _ item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping () -> Void
    ) {
        reply()
    }

    // MARK: - FSVolume.XattrHandler (Native Bazel `devfs.sha256` — Zero AppleDouble!)

    public var xattrOperationsInhibited: Bool { false }

    public func getXattr(
        named name: FSFileName,
        of item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSGetXattrResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        if name.string == "devfs.sha256", let data = readDigestXattr(for: di.ino) {
            reply(FSGetXattrResult(xattrValue: data), nil)
            return
        }
        reply(nil, Self.posixError(ENOATTR))
    }

    public func setXattr(
        named name: FSFileName,
        to value: Data?,
        on item: FSItem,
        policy: FSVolume.SetXattrPolicy,
        context: FSContext,
        replyHandler reply: @escaping (FSSetXattrResult?, (any Error)?) -> Void
    ) {
        let s = name.string ?? ""
        if s == "devfs.sha256" {
            // Read-only computed digest xattr; never return ENOTSUP (which triggers XNU `._*` AppleDouble fallback).
            reply(nil, Self.posixError(EACCES))
            return
        }
        if s.hasPrefix("com.apple.") {
            // Accept macOS provenance/quarantine/Finder metadata as a no-op so XNU never creates `._*` AppleDouble files!
            reply(FSSetXattrResult(freeSpace: .noUpdate), nil)
            return
        }
        reply(nil, Self.posixError(EPERM))
    }

    public func listXattrs(
        of item: FSItem,
        context: FSContext,
        replyHandler reply: @escaping (FSListXattrsResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        var digest = [UInt8](repeating: 0, count: 32)
        if devfs_get_digest_xattr(handle, di.ino, &digest) == 0 {
            reply(FSListXattrsResult(xattrNames: [FSFileName(string: "devfs.sha256")]), nil)
        } else {
            reply(FSListXattrsResult(xattrNames: []), nil)
        }
    }
}
