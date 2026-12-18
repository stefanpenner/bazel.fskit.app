import Foundation
import FSKit

@available(macOS 27.0, *)
private struct DevFSJsonConfig: Decodable {
    var mount_root: String?
    var ros_port: UInt16?
    var remote_cache: String?
    var header_key: String?
    var header_val: String?
    var tls_ca: String?
}

@available(macOS 27.0, *)
public final class DevFSFileSystem: FSUnaryFileSystem, FSUnaryFileSystemOperations, @unchecked Sendable {
    private var volume: DevFSVolume?
    private var scopedURL: URL?

    public func probeResource(
        resource: FSResource,
        replyHandler reply: @escaping (FSProbeResult?, (any Error)?) -> Void
    ) {
        guard let pathRes = resource as? FSPathURLResource else {
            reply(FSProbeResult.notRecognized, nil)
            return
        }
        let cid = FSContainerIdentifier(uuid: UUID())
        let name = pathRes.url.lastPathComponent.isEmpty ? "bazelfs" : pathRes.url.lastPathComponent
        reply(FSProbeResult.usable(name: name, containerID: cid), nil)
    }

    public func loadResource(
        resource: FSResource,
        options: FSTaskOptions,
        replyHandler reply: @escaping (FSVolume?, (any Error)?) -> Void
    ) {
        guard let pathRes = resource as? FSPathURLResource else {
            reply(nil, NSError(domain: NSPOSIXErrorDomain, code: Int(EINVAL)))
            return
        }
        let accessed = pathRes.url.startAccessingSecurityScopedResource()
        if accessed {
            self.scopedURL = pathRes.url
        }
        do {
            let vid = FSVolume.Identifier(uuid: UUID())
            let casRoot = pathRes.url.path
            let cfgURL = pathRes.url.appendingPathComponent("devfs.json")
            var rosCfg = DevFSVolume.RosConfig()
            if let data = try? Data(contentsOf: cfgURL),
               let parsed = try? JSONDecoder().decode(DevFSJsonConfig.self, from: data)
            {
                if let m = parsed.mount_root { rosCfg.mountRoot = m }
                if let p = parsed.ros_port { rosCfg.rosPort = p }
                if let r = parsed.remote_cache { rosCfg.remoteCache = r }
                if let k = parsed.header_key { rosCfg.headerKey = k }
                if let v = parsed.header_val { rosCfg.headerVal = v }
                if let ca = parsed.tls_ca { rosCfg.tlsCaPath = ca }
            }
            let vol = try DevFSVolume(
                volumeID: vid,
                volumeName: FSFileName(string: "bazelfs"),
                casRoot: casRoot,
                ros: rosCfg
            )
            self.volume = vol
            self.containerStatus = .ready
            reply(vol, nil)
        } catch {
            if accessed {
                pathRes.url.stopAccessingSecurityScopedResource()
                self.scopedURL = nil
            }
            reply(nil, error)
        }
    }

    public func unloadResource(
        resource: FSResource,
        options: FSTaskOptions,
        replyHandler reply: @escaping ((any Error)?) -> Void
    ) {
        self.volume = nil
        if let u = self.scopedURL {
            u.stopAccessingSecurityScopedResource()
            self.scopedURL = nil
        }
        reply(nil)
    }
}

@available(macOS 27.0, *)
@main
struct DevFSExtension: UnaryFileSystemExtension {
    let fileSystem = DevFSFileSystem()
}
