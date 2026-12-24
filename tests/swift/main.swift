import Foundation

var failed = 0
func check(_ ok: Bool, _ what: String) {
    print(ok ? "ok   \(what)" : "FAIL \(what)")
    if !ok { failed += 1 }
}

/// One supervisor tick: does it start a mount at `now`? A started mount stays in flight.
func tick(_ p: inout MountPolicy, mounted: Bool = false, held: Bool = false, now: TimeInterval) -> Bool {
    p.claim() && p.keepForRemount(mounted ? .mounted : .notMounted, held: held, now: now)
}

// (a) Ports: the host and the extension start in any order.
check(DefaultPorts.hostListen != DefaultPorts.extensionRos, "extension default port differs from host listen port")

// (b) A lost mount leads to a new mount.
var p = MountPolicy()
check(tick(&p, now: 100), "lost mount starts a mount")
check(!tick(&p, now: 200), "no second mount while one is in flight")
check(!p.claim(), "menu cannot claim while a mount is in flight")
p.finish(ok: true, now: 200)
check(!tick(&p, mounted: true, now: 205), "mounted volume is left alone")
check(tick(&p, now: 210), "a second loss starts a mount")

p = MountPolicy()
check(p.claim(), "menu claims an idle gate")
check(!tick(&p, now: 0), "supervisor does not mount during a menu remount")

p = MountPolicy()
check(!tick(&p, held: true, now: 0), "a hold file stops the mount")
check(tick(&p, now: 5), "removing the hold file allows the mount")

// Bounded backoff: 5, 10, 20, ... then 300 s at most.
p = MountPolicy()
var now: TimeInterval = 0
check(tick(&p, now: now), "first attempt is immediate")
for delay: TimeInterval in [5, 10, 20, 40, 80, 160, 300, 300] {
    p.finish(ok: false, now: now)
    check(!tick(&p, now: now + delay - 1), "waits \(Int(delay)) s after a failure")
    now += delay
    check(tick(&p, now: now), "retries after \(Int(delay)) s")
}
for _ in 0..<2000 {
    p.finish(ok: false, now: now)
    now += 300
    _ = tick(&p, now: now)
}
p.finish(ok: false, now: now)
check(tick(&p, now: now + 300), "delay stays at 300 s after many failures")
p.finish(ok: false, now: now)
check(!tick(&p, mounted: true, now: now), "a mounted volume ends the backoff")
check(tick(&p, now: now + 1), "the next loss mounts immediately")

// An unknown probe never starts a mount and keeps the backoff.
p = MountPolicy()
check(tick(&p, now: 0), "mount before unknown")
p.finish(ok: false, now: 0)
check(!(p.claim() && p.keepForRemount(.unknown, held: false, now: 1000)), "unknown probe does not mount")
check(p.failures == 1 && p.claim(), "unknown probe releases the claim and keeps the backoff")

// Mount table match.
let dir = NSTemporaryDirectory() + "mount-tests-\(getpid())"
try! FileManager.default.createDirectory(atPath: dir + "/cas", withIntermediateDirectories: true)
let real = [MountEntry(type: "bazelfs", path: "/private/var/mnt")]
check(MountTable(mountPoint: "/private/var/mnt").probe(real) == .mounted, "finds the bazelfs mount")
check(MountTable(mountPoint: "/private/var").probe(real) == .notMounted, "does not match a parent path")
check(MountTable(mountPoint: "/private/var/mnt").probe(nil) == .unknown, "a failed probe is unknown")
try! FileManager.default.createSymbolicLink(atPath: dir + "/parent", withDestinationPath: "/private/var")
check(MountTable(mountPoint: dir + "/parent/mnt").probe(real) == .mounted, "resolves a symlinked parent")
try! FileManager.default.createSymbolicLink(atPath: dir + "/last", withDestinationPath: "/private/var/mnt")
check(MountTable(mountPoint: dir + "/last").probe(real) == .mounted, "resolves a symlinked mount point")
try! FileManager.default.createSymbolicLink(atPath: dir + "/twice", withDestinationPath: "last")
check(MountTable(mountPoint: dir + "/twice").probe(real) == .mounted, "resolves a relative link to a link")
try! FileManager.default.createDirectory(atPath: dir + "/Case/Mnt", withIntermediateDirectories: true)
if FileManager.default.fileExists(atPath: dir + "/case/mnt") {  // a volume that ignores letter case
    let resolvedDir = realpath(dir, nil)!
    let listed = [MountEntry(type: "bazelfs", path: String(cString: resolvedDir) + "/Case/Mnt")]
    free(resolvedDir)
    check(MountTable(mountPoint: dir + "/case/mnt").probe(listed) == .mounted, "matches a path given in another letter case")
}
check(MountTable(mountPoint: "/dev", type: "devfs").probe() == .mounted, "the real probe finds a real mount")

// The real probe holds no file descriptor, on a thread with no run loop.
func openFds() -> Int { (0..<min(getdtablesize(), 10240)).filter { fcntl($0, F_GETFD) != -1 }.count }
func onThread(_ body: @escaping @Sendable () -> Void) {
    let done = DispatchSemaphore(value: 0)
    Thread.detachNewThread { body(); done.signal() }
    done.wait()
}
do {
    let before = openFds()
    onThread { let t = MountTable(mountPoint: "/private/var/mnt"); for _ in 0..<200 { _ = t.probe() } }
    let after = openFds()
    check(after == before, "200 real probes keep \(before) fds (now \(after))")
}

// The wiring: the supervisor with a fake volume.
final class World: @unchecked Sendable {
    private let lock = NSLock()
    private var _state = MountProbe.notMounted, _mounts = 0, _unmounts = 0, _probes = 0, _ticks = 0.0
    var fail = false
    var spawn = false
    var gate: DispatchSemaphore?
    private func locked<T>(_ body: () -> T) -> T { lock.lock(); defer { lock.unlock() }; return body() }
    var state: MountProbe { get { locked { _state } } set { locked { _state = newValue } } }
    var probes: Int { locked { _probes } }
    func probe() -> MountProbe { locked { _probes += 1; return _state } }
    var mounts: Int { locked { _mounts } }
    var unmounts: Int { locked { _unmounts } }
    /// Each call is far later than the last, so that the backoff never blocks.
    func now() -> TimeInterval { locked { _ticks += 1000; return _ticks } }
    func mount() -> String? {
        locked { _mounts += 1 }
        gate?.wait()
        if spawn {
            let p = Process(), pipe = Pipe()
            p.executableURL = URL(fileURLWithPath: "/usr/bin/true")
            p.standardError = pipe
            try! p.run()
            _ = pipe.fileHandleForReading.readDataToEndOfFile()
            p.waitUntilExit()
        }
        if fail { return "no" }
        state = .mounted
        return nil
    }
    func unmount() { locked { _unmounts += 1; _state = .notMounted } }
}
func start(_ w: World, cas: String = dir + "/cas", interval: TimeInterval = 0.001) throws -> MountSupervisor {
    try MountSupervisor.start(casRoot: cas, mountPoint: dir + "/mnt", probe: { w.probe() },
                              mount: { w.mount() }, unmount: { _ in w.unmount() },
                              now: { w.now() }, interval: interval, settle: 0, log: { _ in })
}
/// Waits for a condition. The limit only guards against a hang.
func eventually(_ ok: () -> Bool) -> Bool {
    let limit = DispatchTime.now() + 60
    while !ok() {
        if DispatchTime.now() > limit { return false }
        usleep(1000)
    }
    return true
}
/// Waits until the supervisor finished a whole tick that saw the present state.
/// The second new probe starts only after the first tick and its pool ended.
func ticked(_ w: World) -> Bool {
    let seen = w.probes
    return eventually { w.probes >= seen + 2 }
}
/// The supervisor holds the claim for a moment in each tick.
func claim(_ s: MountSupervisor) -> (@Sendable () throws -> Void)? {
    var work: (@Sendable () throws -> Void)?
    _ = eventually { work = s.beginRemount(force: false); return work != nil }
    return work
}
let holdFile = dir + "/cas/" + MountPolicy.holdFileName

var w = World()
_ = try! start(w)
check(w.mounts == 1, "start mounts")
w.state = .notMounted
check(eventually { w.mounts == 2 }, "the started supervisor mounts a lost volume")
w.state = .unknown
check(ticked(w) && w.mounts == 2, "the supervisor does not mount on an unknown probe")

w = World()
w.fail = true
check((try? start(w)) == nil, "start reports a failed first mount")

FileManager.default.createFile(atPath: holdFile, contents: nil)
w = World()
let held = try! start(w)
check(ticked(w) && w.mounts == 0, "a hold file stops the startup mount and the supervisor")
let work = claim(held)
check(work != nil && !FileManager.default.fileExists(atPath: holdFile), "a remount ends the hold")
// A refused claim gives no signal. This wait cannot report a false failure, and
// "one remount at a time" checks the claim without a wait.
usleep(50_000)
check(w.mounts == 0, "the supervisor does not mount while a remount holds the claim")
check(held.beginRemount(force: false) == nil, "one remount at a time")
w.state = .mounted
try! work!()
check(w.unmounts == 1 && w.mounts == 1, "a remount unmounts and then mounts")

w = World()
w.state = .mounted
let menu = try! start(w, interval: 3600)
w.state = .unknown
let unknownWork = menu.beginRemount(force: false)!
check((try? unknownWork()) == nil && w.mounts == 0 && w.unmounts == 0, "a remount changes nothing on an unknown probe")
check(menu.beginRemount(force: false) != nil, "a failed remount releases the claim")

w = World()
w.state = .mounted
let busy = try! start(w)
w.gate = DispatchSemaphore(value: 0)
w.state = .notMounted
check(eventually { w.mounts == 1 }, "supervisor mount is in flight")
check(busy.beginRemount(force: false) == nil, "no remount while the supervisor mounts")
w.gate!.signal()

// A mount runs tools with pipes. The supervisor thread must drain them.
w = World()
w.state = .mounted
let leak = try! start(w)
w.fail = true
w.spawn = true
let before = openFds()
w.state = .notMounted
check(eventually { w.mounts >= 100 }, "100 failed mount attempts ran")
w.state = .mounted
check(ticked(w), "the last mount attempt ended")
// Process closes some handles after it returns. A real leak never comes back down.
_ = eventually { openFds() <= before }
let after = openFds()
check(after <= before, "100 mount attempts keep \(before) fds (now \(after))")
_ = leak

try? FileManager.default.removeItem(atPath: dir)
exit(failed == 0 ? 0 : 1)
