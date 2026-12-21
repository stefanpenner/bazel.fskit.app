#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d /tmp/bazelfs_fskit_hash_verify.XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT

cat > "$TMP_DIR/verify_main.m" <<'EOF'
#import <Foundation/Foundation.h>
#import <FSKit/FSKit.h>
#import <objc/runtime.h>
#import "FSKitHashFix.h"

static double now_ms(void) {
    return CFAbsoluteTimeGetCurrent() * 1000.0;
}

int main(int argc, const char *argv[]) {
    @autoreleasepool {
        int active = bazelfs_fskit_hash_fix_active();
        const char *disable = getenv("BAZELFS_DISABLE_FH_HASH_FIX");
        int expect_active = (disable && strcmp(disable, "1") == 0) ? 0 : 1;
        fprintf(stderr, "FSKitHashFix active=%d (expected=%d)\n", active, expect_active);
        if (active != expect_active) {
            fprintf(stderr, "FAIL: unexpected active state\n");
            return 2;
        }

        // C3 check: NSObject -hash must NOT be modified!
        Method nsObjHash = class_getInstanceMethod([NSObject class], @selector(hash));
        Class fhCls = NSClassFromString(@"FSFileHandle");
        Method fhHash = class_getInstanceMethod(fhCls, @selector(hash));
        if (method_getImplementation(nsObjHash) == method_getImplementation(fhHash)) {
            fprintf(stderr, "FAIL: FSFileHandle -hash aliases NSObject -hash\n");
            return 3;
        }

        // Hash-equality contract across copy() and NSSecureCoding archive/unarchive.
        for (int i = 0; i < 1000; i++) {
            FSItem *item = [[FSItem alloc] init];
            id fh = [item valueForKey:@"fileHandle"];
            id copied = [fh copy];
            if (![fh isEqual:copied] || [fh hash] != [copied hash]) {
                fprintf(stderr, "FAIL: copy hash mismatch at %d\n", i);
                return 4;
            }
            NSError *err = nil;
            NSData *archived = [NSKeyedArchiver archivedDataWithRootObject:fh requiringSecureCoding:YES error:&err];
            id unarchived = [NSKeyedUnarchiver unarchivedObjectOfClass:fhCls fromData:archived error:&err];
            if (!unarchived || ![fh isEqual:unarchived] || [fh hash] != [unarchived hash]) {
                fprintf(stderr, "FAIL: NSSecureCoding hash mismatch at %d\n", i);
                return 5;
            }
        }

        if (!active) {
            fprintf(stderr, "PASS: opt-out disable verified cleanly\n");
            return 0;
        }

        // 200k live handles + 6 rounds x 100k churn keeping 5k hot directories pinned!
        // Unpatched macOS 27.0 explodes from 48 ms -> 2,319 ms -> 4,256 ms -> >29,000 ms.
        const int LIVE = 200000;
        const int HOT = 5000;
        NSMutableDictionary *dict = [NSMutableDictionary dictionaryWithCapacity:LIVE];
        NSMutableArray *keys = [NSMutableArray arrayWithCapacity:LIVE];
        for (int i = 0; i < LIVE; i++) {
            FSItem *item = [[FSItem alloc] init];
            id fh = [item valueForKey:@"fileHandle"];
            dict[fh] = item;
            [keys addObject:fh];
        }
        for (int round = 1; round <= 6; round++) {
            double t0 = now_ms();
            @autoreleasepool {
                for (int step = 0; step < 100000; step++) {
                    int idx = HOT + ((round * 100000 + step) % (LIVE - HOT));
                    [dict removeObjectForKey:keys[idx]];
                    FSItem *item = [[FSItem alloc] init];
                    id fh = [item valueForKey:@"fileHandle"];
                    dict[fh] = item;
                    keys[idx] = fh;
                }
            }
            double dt = now_ms() - t0;
            double l0 = now_ms();
            int hits = 0;
            for (int i = 0; i < 1000; i++) {
                if (dict[keys[(i * 997) % LIVE]] != nil) hits++;
            }
            double ldt = now_ms() - l0;
            fprintf(stderr, "round %d: 100k churn = %.1f ms | 1k lookups = %.3f ms (hits=%d)\n", round, dt, ldt, hits);
            if (hits != 1000 || dt > 1500.0 || ldt > 5.0) {
                fprintf(stderr, "FAIL: round %d exceeded O(1) latency budget (churn=%.1fms lookup=%.3fms)\n", round, dt, ldt);
                return 6;
            }
        }
        fprintf(stderr, "PASS: 200k-live x 600k-churn FSFileHandle dictionary stayed O(1)!\n");
    }
    return 0;
}
EOF

clang -fobjc-arc -O2 -Wall -Werror \
    -I"$REPO_ROOT/fskit" \
    "$REPO_ROOT/fskit/FSKitHashFix.m" \
    "$TMP_DIR/verify_main.m" \
    -framework Foundation -framework FSKit \
    -o "$TMP_DIR/verify_fskit_hash"

"$TMP_DIR/verify_fskit_hash"
BAZELFS_DISABLE_FH_HASH_FIX=1 "$TMP_DIR/verify_fskit_hash"
