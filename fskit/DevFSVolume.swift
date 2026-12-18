import Foundation
import FSKit
import OSLog

private let devfsLog = Logger(subsystem: "app.fskit.bazel", category: "volume")

/// FSKit V3 item wrapper mapping directly to a monotonic `devfs::tcb::core::InodeId`.
@available(macOS 27.0, *)
public final class DevFSItem: FSItem, @unchecked Sendable {
    public let ino: UInt64

    public init(ino: UInt64) {
        self.ino = ino
        super.init()
    }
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
    public let handle: OpaquePointer
    public let rosPort: UInt16
    private let itemLock = NSLock()
    private var items: [UInt64: DevFSItem] = [:]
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

    public init(volumeID: FSVolume.Identifier, volumeName: FSFileName, casRoot: String) throws {
        guard let h = devfs_open(casRoot, getuid(), getgid()) else {
            throw Self.posixError(EIO)
        }
        self.handle = h
        self.rosPort = 0
        super.init(volumeID: volumeID, volumeName: volumeName)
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
        self.handle = h
        self.rosPort = boundPort
        super.init(volumeID: volumeID, volumeName: volumeName)
        let rawSelf = Unmanaged.passUnretained(self).toOpaque()
        devfs_set_mutation_hook(h, { ctx, dirIno, replacedIno in
            guard let ctx else { return }
            let vol = Unmanaged<DevFSVolume>.fromOpaque(ctx).takeUnretainedValue()
            vol.handleOutOfBandMutation(dirIno: dirIno, replacedIno: replacedIno)
        }, rawSelf)
    }

    deinit {
        devfs_set_mutation_hook(handle, nil, nil)
        devfs_close(handle)
    }

    private func cachedItem(for ino: UInt64) -> DevFSItem? {
        itemLock.lock()
        defer { itemLock.unlock() }
        return items[ino]
    }

    private func handleOutOfBandMutation(dirIno: UInt64, replacedIno: UInt64) {
        // FSKit V3 `setCacheState` supports regular files (revoking stale vnodes/page-caches on replacement);
        // directory negative-dentry invalidation is handled synchronously by `bazel.fskit.app`'s host ROS proxy.
        if replacedIno != 0, let oldItem = cachedItem(for: replacedIno) {
            if let err = self.setCacheState(
                for: oldItem,
                cacheMode: .none,
                coherencyType: .noCache,
                action: .revoke
            ) {
                devfsLog.warning("setCacheState(.revoke) on replaced ino=\(replacedIno) failed: \(err.localizedDescription, privacy: .public)")
            }
        }
    }

    private func item(for ino: UInt64) -> DevFSItem {
        itemLock.lock()
        defer { itemLock.unlock() }
        if let existing = items[ino] {
            return existing
        }
        let created = DevFSItem(ino: ino)
        items[ino] = created
        return created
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
        attrs.type = toFSItemType(a.ftype)
        attrs.mode = a.mode
        attrs.linkCount = a.nlink
        attrs.uid = a.uid
        attrs.gid = a.gid
        attrs.size = a.size
        attrs.allocSize = (a.size + 4095) & ~4095
        attrs.accessTime = timespec(tv_sec: Int(a.atime_sec), tv_nsec: Int(a.atime_nsec))
        attrs.modifyTime = timespec(tv_sec: Int(a.mtime_sec), tv_nsec: Int(a.mtime_nsec))
        attrs.changeTime = timespec(tv_sec: Int(a.ctime_sec), tv_nsec: Int(a.ctime_nsec))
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
        caps.supportsFastStatFS = true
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
        let root = item(for: rootIno)
        reply(FSActivateResult(rootItem: root), nil)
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
        if let di = item as? DevFSItem, di.ino != devfs_root_ino(handle) {
            itemLock.lock()
            items.removeValue(forKey: di.ino)
            itemLock.unlock()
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
        let found = item(for: attr.ino)
        reply(FSLookupItemResult(foundItem: found, itemName: name, itemAttributes: Self.toFSAttributes(attr)), nil)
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
        let setSize = newAttributes.isValid(.size)
        let setMtime = newAttributes.isValid(.modifyTime)
        var attr = DevFsAttr()
        let rc = devfs_setattr(
            handle,
            di.ino,
            setMode, setMode ? newAttributes.mode : 0,
            setSize, setSize ? newAttributes.size : 0,
            setMtime,
            setMtime ? UInt32(max(0, newAttributes.modifyTime.tv_sec)) : 0,
            setMtime ? UInt32(max(0, newAttributes.modifyTime.tv_nsec)) : 0,
            &attr
        )
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        reply(FSSetAttributesResult(attributes: Self.toFSAttributes(attr), freeSpace: .noUpdate), nil)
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
        let rc = name.data.withUnsafeBytes { raw -> Int32 in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
            switch type {
            case .directory:
                return devfs_mkdir(handle, dir.ino, base, raw.count, mode, &attr)
            case .file:
                return devfs_create(handle, dir.ino, base, raw.count, mode, &attr)
            default:
                return ENOTSUP
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        var dirAttr = DevFsAttr()
        _ = devfs_getattr(handle, dir.ino, &dirAttr)
        let newItem = item(for: attr.ino)
        reply(
            FSCreateItemResult(
                newItem: newItem,
                newItemName: name,
                newItemAttributes: Self.toFSAttributes(attr),
                directoryAttributes: Self.toFSAttributes(dirAttr),
                freeSpace: .noUpdate
            ),
            nil
        )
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
        let rc = name.data.withUnsafeBytes { nRaw -> Int32 in
            contents.data.withUnsafeBytes { tRaw -> Int32 in
                guard let nb = nRaw.bindMemory(to: UInt8.self).baseAddress,
                      let tb = tRaw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
                return devfs_symlink(handle, dir.ino, nb, nRaw.count, tb, tRaw.count, &attr)
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        var dirAttr = DevFsAttr()
        _ = devfs_getattr(handle, dir.ino, &dirAttr)
        let sym = item(for: attr.ino)
        reply(
            FSCreateSymlinkResult(
                newItem: sym,
                newItemName: name,
                newItemAttributes: Self.toFSAttributes(attr),
                directoryAttributes: Self.toFSAttributes(dirAttr),
                freeSpace: .noUpdate
            ),
            nil
        )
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
        var buf = [UInt8](repeating: 0, count: 4096)
        var outLen = 0
        let rc = devfs_readlink(handle, di.ino, &buf, buf.count, &outLen)
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        var attr = DevFsAttr()
        _ = devfs_getattr(handle, di.ino, &attr)
        let target = FSFileName(data: Data(buf[0..<outLen]))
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
        let isDir = (devfs_getattr(handle, target.ino, &targetAttr) == 0 && targetAttr.ftype == 2)
        var dirAttr = DevFsAttr()
        let rc = name.data.withUnsafeBytes { raw -> Int32 in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
            return devfs_remove(handle, dir.ino, base, raw.count, isDir, &dirAttr)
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
        var overAttr = DevFsAttr()
        let hasOver = (overItem as? DevFSItem).map { devfs_getattr(handle, $0.ino, &overAttr) == 0 } ?? false
        let rc = sourceName.data.withUnsafeBytes { sRaw -> Int32 in
            destinationName.data.withUnsafeBytes { dRaw -> Int32 in
                guard let sb = sRaw.bindMemory(to: UInt8.self).baseAddress,
                      let db = dRaw.bindMemory(to: UInt8.self).baseAddress else { return EINVAL }
                return devfs_rename(handle, sDir.ino, sb, sRaw.count, dDir.ino, db, dRaw.count)
            }
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        var itemAttr = DevFsAttr()
        var sAttr = DevFsAttr()
        var dAttr = DevFsAttr()
        _ = devfs_getattr(handle, di.ino, &itemAttr)
        _ = devfs_getattr(handle, sDir.ino, &sAttr)
        _ = devfs_getattr(handle, dDir.ino, &dAttr)
        reply(
            FSRenameItemResult(
                newName: destinationName,
                renamedItemAttributes: Self.toFSAttributes(itemAttr),
                sourceDirectoryAttributes: Self.toFSAttributes(sAttr),
                destinationDirectoryAttributes: Self.toFSAttributes(dAttr),
                overItemAttributes: hasOver ? Self.toFSAttributes(overAttr) : nil,
                freeSpace: .noUpdate
            ),
            nil
        )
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
        var rawEntries = [DevFsDirEntry](repeating: DevFsDirEntry(), count: 256)
        var curCookie = cookie.rawValue
        while true {
            var count = 0
            var eof = false
            let rc = devfs_readdir(handle, dir.ino, curCookie, &rawEntries, rawEntries.count, &count, &eof)
            if rc != 0 {
                reply(nil, Self.posixError(rc))
                return
            }
            if count == 0 {
                break
            }
            var filled = false
            for i in 0..<count {
                var e = rawEntries[i]
                let nameData = withUnsafeBytes(of: &e.name) { Data($0.prefix(Int(e.name_len))) }
                let fsName = FSFileName(data: nameData)
                var entryAttrs: FSItem.Attributes? = nil
                if attributes != nil {
                    var a = DevFsAttr()
                    if devfs_getattr(handle, e.ino, &a) == 0 {
                        entryAttrs = Self.toFSAttributes(a)
                    }
                }
                let fits = packer.packEntry(
                    name: fsName,
                    itemType: Self.toFSItemType(e.ftype),
                    itemID: FSItem.Identifier(e.ino),
                    nextCookie: FSDirectoryCookie(e.cookie),
                    attributes: entryAttrs
                )
                if !fits {
                    filled = true
                    break
                }
                curCookie = e.cookie
            }
            if filled || eof {
                break
            }
        }
        reply(FSEnumerateDirectoryResult(verifier: 1), nil)
    }

    // MARK: - FSVolume.ReadWriteHandler

    public func read(
        from item: FSItem,
        at offset: off_t,
        length: Int,
        into buffer: FSMutableFileDataBuffer,
        replyHandler reply: @escaping (FSReadFileResult?, (any Error)?) -> Void
    ) {
        guard let di = item as? DevFSItem, offset >= 0 else {
            reply(nil, Self.posixError(EINVAL))
            return
        }
        let execRead = {
            var actuallyRead = 0
            var attr = DevFsAttr()
            let rc: Int32 = buffer.withUnsafeMutableBytes { raw in
                let cap = min(length, raw.count)
                let ptr = raw.bindMemory(to: UInt8.self).baseAddress
                return devfs_read(self.handle, di.ino, UInt64(offset), ptr, cap, &actuallyRead, &attr)
            }
            if rc != 0 {
                reply(nil, Self.posixError(rc))
                return
            }
            reply(FSReadFileResult(bytesRead: actuallyRead, itemAttributes: Self.toFSAttributes(attr)), nil)
        }
        if devfs_is_read_local(handle, di.ino) {
            execRead()
        } else {
            // Never block FSKit's XPC queue on remote TLS BuildBuddy fetches; run concurrently!
            remoteReadQueue.async(execute: execRead)
        }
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
        var written = 0
        var attr = DevFsAttr()
        let rc: Int32 = contents.withUnsafeBytes { raw in
            let ptr = raw.bindMemory(to: UInt8.self).baseAddress
            return devfs_write(handle, di.ino, UInt64(offset), ptr, raw.count, &written, &attr)
        }
        if rc != 0 {
            reply(nil, Self.posixError(rc))
            return
        }
        reply(
            FSWriteFileResult(
                bytesWritten: written,
                itemAttributes: Self.toFSAttributes(attr),
                freeSpace: .noUpdate
            ),
            nil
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
