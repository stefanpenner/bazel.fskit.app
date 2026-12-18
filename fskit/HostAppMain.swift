import Foundation

@main
struct DevFSHostApp {
    static func main() {
        print("DevFS FSKit Host App (extension bundle container).")
        RunLoop.main.run(until: Date(timeIntervalSinceNow: 0.1))
    }
}
