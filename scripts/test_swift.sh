#!/usr/bin/env bash
# Tests the host's pure mount and port logic. Mounts nothing and opens no port.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

grep -q 'var rosPort: UInt16 = DefaultPorts.extensionRos$' fskit/BazelFSVolume.swift \
  || { echo "FAIL extension default port is not DefaultPorts.extensionRos"; exit 1; }

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
swiftc -swift-version 5 fskit/DefaultPorts.swift fskit/MountPolicy.swift fskit/MountSupervisor.swift tests/swift/main.swift -o "$out/tests"
"$out/tests"
