import Foundation

/// Decides when the host mounts again. One claim at a time: the supervisor and the
/// menu both take it before they touch the mount. `tla/MountGate.tla` is the model.
///
/// Every unmount that the host did not make counts as a lost mount. To keep the
/// volume unmounted, create the hold file in the CAS root, or stop the host.
struct MountPolicy: Equatable {
    static let holdFileName = "mount-hold"
    static let firstDelay: TimeInterval = 5
    static let maxDelay: TimeInterval = 300

    private(set) var busy = false
    private(set) var failures = 0
    private(set) var notBefore: TimeInterval = 0

    static func delay(afterFailures n: Int) -> TimeInterval {
        min(maxDelay, firstDelay * pow(2, Double(n - 1)))
    }

    /// Takes the right to unmount or mount. False when another caller holds it.
    mutating func claim() -> Bool {
        guard !busy else { return false }
        busy = true
        return true
    }

    /// The claim holder asks whether to mount now. False releases the claim.
    /// Probe `state` after the claim, so that the answer cannot be stale.
    mutating func keepForRemount(_ state: MountProbe, held: Bool, now: TimeInterval) -> Bool {
        if state == .mounted || held {
            failures = 0
            notBefore = 0
        }
        let mount = state == .notMounted && !held && now >= notBefore
        busy = mount
        return mount
    }

    /// Releases the claim after a mount attempt.
    mutating func finish(ok: Bool, now: TimeInterval) {
        busy = false
        if ok {
            notBefore = 0
        } else {
            failures += 1
            notBefore = now + Self.delay(afterFailures: failures)
        }
    }
}
