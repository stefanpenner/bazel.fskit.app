// Isolated macOS 27.0 (26A*) compatibility workaround for Apple FSKit's unmixed sequential
// `-[FSFileHandle hash]` causing O(N^2) linear-probing walls in `FSModuleVolume.fileHandleToItemTable`.
//
// OUTSIDE Rust TCB. Removal condition: remove once Apple mixes `FSFileHandle -hash` in FSKit.framework.
// Opt-out: set environment variable `BAZELFS_DISABLE_FH_HASH_FIX=1`.
//
// Safety invariants (C2-C8):
// - Installed in `__attribute__((constructor))` at image load BEFORE `main()`/`ExtensionMain` creates any volume.
// - Gated strictly to macOS 27.0 (`kern.osversion` prefix `"26A"`); unknown future builds are left untouched.
// - Uses `class_copyMethodList` directly on `FSFileHandle` (never superclasses / `NSObject`) + exact `"Q16@0:8"` ABI.
// - Atomically publishes original `IMP` BEFORE `method_setImplementation`; replacement is lock-free & alloc-free.

#import "FSKitHashFix.h"

#import <Foundation/Foundation.h>
#import <objc/runtime.h>
#import <stdatomic.h>
#import <stdlib.h>
#import <string.h>
#import <sys/sysctl.h>

typedef NSUInteger (*BazelFsHashImp)(id, SEL);

static _Atomic(uintptr_t) s_origHashImp = 0;
static _Atomic(int) s_fixActive = 0;

static inline uint64_t bazelfs_splitmix64(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
}

static NSUInteger bazelfs_mixed_fh_hash(id self, SEL _cmd) {
    BazelFsHashImp orig = (BazelFsHashImp)atomic_load_explicit(&s_origHashImp, memory_order_acquire);
    if (!orig) {
        return (NSUInteger)(uintptr_t)self;
    }
    uint64_t raw = (uint64_t)orig(self, _cmd);
    return (NSUInteger)bazelfs_splitmix64(raw);
}

static int is_supported_fskit_build(void) {
    char osvers[64] = {0};
    size_t len = sizeof(osvers) - 1;
    if (sysctlbyname("kern.osversion", osvers, &len, NULL, 0) != 0) {
        return 0;
    }
    return strncmp(osvers, "26A", 3) == 0;
}

__attribute__((constructor))
static void bazelfs_install_fskit_hash_fix(void) {
    const char *disable = getenv("BAZELFS_DISABLE_FH_HASH_FIX");
    if (disable && strcmp(disable, "1") == 0) {
        return;
    }
    if (!is_supported_fskit_build()) {
        return;
    }
    Class cls = NSClassFromString(@"FSFileHandle");
    if (!cls || class_getSuperclass(cls) != [NSObject class]) {
        return;
    }

    // C3: Only accept a `-hash` method directly declared on `FSFileHandle`, never inherited from `NSObject`.
    SEL hashSel = @selector(hash);
    Method targetMethod = NULL;
    unsigned int count = 0;
    Method *methods = class_copyMethodList(cls, &count);
    if (methods) {
        for (unsigned int i = 0; i < count; i++) {
            if (method_getName(methods[i]) == hashSel) {
                targetMethod = methods[i];
                break;
            }
        }
        free(methods);
    }
    if (!targetMethod) {
        return;
    }

    // C5: Require exact 64-bit `(id, SEL) -> NSUInteger` ObjC type encoding.
    const char *enc = method_getTypeEncoding(targetMethod);
    if (!enc || strcmp(enc, "Q16@0:8") != 0) {
        return;
    }

    IMP orig = method_getImplementation(targetMethod);
    if (!orig || orig == (IMP)bazelfs_mixed_fh_hash) {
        return;
    }

    // C4: Store original IMP with release ordering BEFORE publishing the replacement IMP.
    atomic_store_explicit(&s_origHashImp, (uintptr_t)orig, memory_order_release);
    method_setImplementation(targetMethod, (IMP)bazelfs_mixed_fh_hash);
    atomic_store_explicit(&s_fixActive, 1, memory_order_release);
}

int bazelfs_fskit_hash_fix_active(void) {
    return atomic_load_explicit(&s_fixActive, memory_order_acquire);
}
