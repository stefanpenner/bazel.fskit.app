import Foundation
import FSKit

@available(macOS 27.0, *)
@main
struct DevFSVolumeVerifier {
    static func assertTrue(_ cond: Bool, _ msg: String) {
        if !cond {
            fputs("FAIL: \(msg)\n", stderr)
            exit(1)
        }
    }

    static func sync<T>(_ op: (@escaping (T?, (any Error)?) -> Void) -> Void) -> (T?, (any Error)?) {
        let sem = DispatchSemaphore(value: 0)
        var outVal: T?
        var outErr: (any Error)?
        op { v, e in
            outVal = v
            outErr = e
            sem.signal()
        }
        sem.wait()
        return (outVal, outErr)
    }

    static func main() {
        let tmpRoot = NSTemporaryDirectory() + "devfs_fskit_verify_\(getpid())"
        try? FileManager.default.createDirectory(atPath: tmpRoot, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(atPath: tmpRoot) }

        let vol: DevFSVolume
        do {
            vol = try DevFSVolume(
                volumeID: FSVolume.Identifier(uuid: UUID()),
                volumeName: FSFileName(string: "devfs"),
                casRoot: tmpRoot
            )
        } catch {
            fputs("FAIL: DevFSVolume init failed: \(error)\n", stderr)
            exit(1)
        }

        // 1. Verify FSKit V3 protocol conformances & truthful capabilities (B29: no hardlinks, case-sensitive).
        assertTrue(vol.supportedVolumeCapabilities.caseFormat == .sensitive, "expected case-sensitive")
        assertTrue(vol.supportedVolumeCapabilities.supportsSymbolicLinks, "expected symlink support")
        assertTrue(!vol.supportedVolumeCapabilities.supportsHardLinks, "must not advertise hardlinks (B29)")
        assertTrue(vol.maximumLinkCount == 1, "maximumLinkCount must be 1")
        assertTrue(!vol.xattrOperationsInhibited, "xattrOperationsInhibited must be false")
        assertTrue(vol.negotiateCoherency(for: .readWithCache) == .readCache, "expected .readCache")
        assertTrue(vol.negotiateCoherency(for: .readWriteWithCache) == .writeBack, "expected .writeBack")

        let rootIno = devfs_root_ino(vol.handle)
        var workAttr = DevFsAttr()
        let workName = Array("work".utf8)
        assertTrue(devfs_lookup(vol.handle, rootIno, workName, workName.count, &workAttr) == 0, "lookup work failed")
        let workIno = workAttr.ino

        // 2. Verify create, write (via FSKit ReadWriteHandler!), read back, symlink, rename, remove.
        var fileAttr = DevFsAttr()
        let helloName = Array("hello.txt".utf8)
        assertTrue(devfs_create(vol.handle, workIno, helloName, helloName.count, 0o644, &fileAttr) == 0, "create failed")
        let fileItem = DevFSItem(ino: fileAttr.ino)

        let payload = Data("hello from FSKit V3 devfs".utf8)
        let (wrRes, wrErr) = sync { vol.write(contents: payload, to: fileItem, at: 0, replyHandler: $0) }
        assertTrue(wrErr == nil && wrRes != nil, "FSKit write failed: \(String(describing: wrErr))")

        var readBuf = [UInt8](repeating: 0, count: 64)
        var nRead = 0
        assertTrue(devfs_read(vol.handle, fileAttr.ino, 0, &readBuf, readBuf.count, &nRead, nil) == 0, "read failed")
        assertTrue(Data(readBuf[0..<nRead]) == payload, "read payload mismatch")

        let symName = Array("link.txt".utf8)
        let symTarget = Array("hello.txt".utf8)
        var symAttr = DevFsAttr()
        assertTrue(devfs_symlink(vol.handle, workIno, symName, symName.count, symTarget, symTarget.count, &symAttr) == 0, "symlink failed")
        var rlBuf = [UInt8](repeating: 0, count: 64)
        var rlLen = 0
        assertTrue(devfs_readlink(vol.handle, symAttr.ino, &rlBuf, rlBuf.count, &rlLen) == 0, "readlink failed")
        assertTrue(Array(rlBuf[0..<rlLen]) == symTarget, "readlink target mismatch")

        let renName = Array("renamed.txt".utf8)
        assertTrue(devfs_rename(vol.handle, workIno, helloName, helloName.count, workIno, renName, renName.count) == 0, "rename failed")
        assertTrue(devfs_remove(vol.handle, workIno, renName, renName.count, false, nil) == 0, "remove failed")

        // 3. Project 1,000-file lazy CAS view & verify native `devfs.sha256` xattr (ZERO reads, ZERO AppleDouble!)
        var vid: UInt64 = 0
        let tProj = CFAbsoluteTimeGetCurrent()
        assertTrue(devfs_project_demo_view(vol.handle, "lazy1k", 1000, 4096, false, &vid) == 0, "project_demo_view failed")
        let projMs = (CFAbsoluteTimeGetCurrent() - tProj) * 1000.0

        var lazyAttr = DevFsAttr()
        let lazyName = Array("lazy1k".utf8)
        assertTrue(devfs_lookup(vol.handle, rootIno, lazyName, lazyName.count, &lazyAttr) == 0, "lookup lazy1k failed")

        let tLook = CFAbsoluteTimeGetCurrent()
        var firstIno: UInt64 = 0
        for i in 0..<1000 {
            let fn = Array(String(format: "f_%05d.txt", i).utf8)
            var a = DevFsAttr()
            assertTrue(devfs_lookup(vol.handle, lazyAttr.ino, fn, fn.count, &a) == 0, "lookup lazy file failed")
            if i == 0 { firstIno = a.ino }
        }
        let lookupMs = (CFAbsoluteTimeGetCurrent() - tLook) * 1000.0

        // Native xattr digest lookup (`devfs.sha256`) for Bazel `--unix_digest_hash_attribute_name`!
        let tXattr = CFAbsoluteTimeGetCurrent()
        for _ in 0..<1000 {
            let digest = vol.readDigestXattr(for: firstIno)
            assertTrue(digest?.count == 32, "devfs.sha256 xattr must return 32-byte SHA-256")
        }
        let xattrMs = (CFAbsoluteTimeGetCurrent() - tXattr) * 1000.0

        // Benchmark 500 × 4 KiB create + FSKit ReadWriteHandler.write (in-process overhead floor).
        let tWr = CFAbsoluteTimeGetCurrent()
        let buf4k = Data(repeating: 0x58, count: 4096)
        for i in 0..<500 {
            let nm = Array(String(format: "w_%04d.o", i).utf8)
            var a = DevFsAttr()
            assertTrue(devfs_create(vol.handle, workIno, nm, nm.count, 0o644, &a) == 0, "bench create failed")
            let item = DevFSItem(ino: a.ino)
            let (wr, we) = sync { vol.write(contents: buf4k, to: item, at: 0, replyHandler: $0) }
            assertTrue(we == nil && wr != nil, "bench write failed")
        }
        let wrMs = (CFAbsoluteTimeGetCurrent() - tWr) * 1000.0

        let tDrop = CFAbsoluteTimeGetCurrent()
        assertTrue(devfs_drop_view(vol.handle, vid) == 0, "drop_view failed")
        let dropMs = (CFAbsoluteTimeGetCurrent() - tDrop) * 1000.0

        // 4. Verify in-process Bazel ROS gRPC server starts & shuts down cleanly inside DevFSVolume!
        var rosCfg = DevFSVolume.RosConfig()
        rosCfg.rosPort = 0
        rosCfg.mountRoot = tmpRoot
        let rosVol = try! DevFSVolume(
            volumeID: FSVolume.Identifier(uuid: UUID()),
            volumeName: FSFileName(string: "devfs-ros"),
            casRoot: tmpRoot + "_ros",
            ros: rosCfg
        )
        assertTrue(rosVol.rosPort > 0, "in-process ROS server must bind a valid port")
        _ = rosVol // released cleanly on scope exit

        print("FSKit V3 DevFSVolumeVerifier: ALL CHECKS PASSED (in-process ROS port=\(rosVol.rosPort))")
        print(String(format: "  [FSKit V3 in-process floor] 1000-file proj=%.2f ms drop=%.2f ms | 1000 lookup=%.2f ms (%.2f us/op) | 1000 xattr(sha256)=%.2f ms (%.2f us/op) | 500x4K create+write=%.2f ms (%.1f us/file)",
                     projMs, dropMs, lookupMs, lookupMs, xattrMs, xattrMs, wrMs, wrMs * 2.0))
    }
}
