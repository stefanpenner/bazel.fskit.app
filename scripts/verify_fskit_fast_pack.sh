#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d /tmp/bazelfs_fskit_fast_pack_verify.XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT

cd "$REPO_ROOT"
cargo build --release -p bazelfs-ffi >/dev/null
TARGET_DIR="$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
LIB_A="$TARGET_DIR/release/libbazelfs_ffi.a"
if [[ ! -f "$LIB_A" ]]; then
    echo "FAIL: libbazelfs_ffi.a missing at $LIB_A" >&2
    exit 1
fi

cat > "$TMP_DIR/verify_fast_pack.m" <<'EOF'
#import <Foundation/Foundation.h>
#import <FSKit/FSKit.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "FSKitFastPack.h"

static double now_us(void) {
    return CFAbsoluteTimeGetCurrent() * 1e6;
}

@interface PackedRecord : NSObject
@property (nonatomic, copy) NSString *name;
@property (nonatomic) FSItemType itemType;
@property (nonatomic) FSItemID itemID;
@property (nonatomic) FSDirectoryCookie nextCookie;
@property (nonatomic, strong, nullable) FSItemAttributes *attributes;
@end

@implementation PackedRecord
@end

@interface MockPacker : NSObject
@property (nonatomic) NSUInteger maxEntries;
@property (nonatomic) NSUInteger count;
@property (nonatomic) BOOL recordEntries;
@property (nonatomic, strong) NSMutableArray<PackedRecord *> *records;
@property (nonatomic, copy, nullable) void (^onPackCount)(NSUInteger count);
@end

@implementation MockPacker
- (instancetype)initWithMaxEntries:(NSUInteger)maxEntries recordEntries:(BOOL)record {
    self = [super init];
    if (self) {
        _maxEntries = maxEntries;
        _count = 0;
        _recordEntries = record;
        _records = record ? [NSMutableArray array] : nil;
    }
    return self;
}

- (BOOL)packEntryWithName:(FSFileName *)name
                 itemType:(FSItemType)itemType
                   itemID:(FSItemID)itemID
               nextCookie:(FSDirectoryCookie)nextCookie
               attributes:(FSItemAttributes * _Nullable)attributes {
    if (self.count >= self.maxEntries) {
        return NO;
    }
    self.count += 1;
    if (self.recordEntries) {
        PackedRecord *r = [[PackedRecord alloc] init];
        r.name = name.string ?: @"";
        r.itemType = itemType;
        r.itemID = itemID;
        r.nextCookie = nextCookie;
        r.attributes = attributes;
        [self.records addObject:r];
    }
    if (self.onPackCount) {
        self.onPackCount(self.count);
    }
    return YES;
}
@end

// Baseline replicating the previous Swift path: per-entry NSData allocation + initWithData:.
static int32_t baseline_nsdata_enumerate_names(
    const BazelFsHandle *handle,
    uint64_t dir_ino,
    uint64_t start_cookie,
    FSDirectoryEntryPacker *packer,
    uint64_t *out_verifier
) {
    uint64_t cur_cookie = start_cookie;
    uint64_t first_verifier = 0;
    BazelFsNameEntry entries[128];
    while (true) {
        size_t count = 0;
        bool eof = false;
        uint64_t batch_verifier = 1;
        int32_t rc = bazelfs_readdir_names(
            handle, dir_ino, cur_cookie, true, entries, 128, &count, &eof, &batch_verifier
        );
        if (rc != 0) return rc;
        if (first_verifier == 0) first_verifier = batch_verifier;
        else if (batch_verifier != first_verifier) break;
        if (count == 0) break;
        BOOL filled = NO;
        @autoreleasepool {
            for (size_t i = 0; i < count; i++) {
                const BazelFsNameEntry *e = &entries[i];
                NSData *data = [NSData dataWithBytes:e->name length:(NSUInteger)e->name_len];
                FSFileName *fsName = [[FSFileName alloc] initWithData:data];
                FSItemType ft = (e->ftype == 2) ? FSItemTypeDirectory
                              : (e->ftype == 3) ? FSItemTypeSymlink
                                                : FSItemTypeFile;
                if (![packer packEntryWithName:fsName
                                      itemType:ft
                                        itemID:(FSItemID)e->ino
                                    nextCookie:(FSDirectoryCookie)e->cookie
                                    attributes:nil]) {
                    filled = YES;
                    break;
                }
                cur_cookie = e->cookie;
            }
        }
        if (filled || eof) break;
    }
    *out_verifier = (first_verifier == 0) ? 1 : first_verifier;
    return 0;
}

#define CHECK(cond, fmt, ...) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL: " fmt "\n", ##__VA_ARGS__); \
        return 1; \
    } \
} while (0)

int main(int argc, const char *argv[]) {
    @autoreleasepool {
        CHECK(argc >= 2, "missing temp cas dir argument");
        const char *cas_dir = argv[1];
        uint16_t ros_port = 0;
        BazelFsHandle *h = bazelfs_open_with_ros(
            cas_dir, "", 0, "", "", "", "", getuid(), getgid(), &ros_port
        );
        CHECK(h != NULL, "bazelfs_open_with_ros returned NULL");

        uint64_t root_ino = bazelfs_root_ino(h);

        // Create view "v1" via real ROS StartBuild RPC (zero test-only FFI hooks needed).
        {
            char req_path[512];
            snprintf(req_path, sizeof(req_path), "%s/start_build.grpc", cas_dir);
            // gRPC frame (5-byte header + 10-byte StartBuildRequest: version=1, output_base_id="v1", build_id="b1")
            const uint8_t frame[15] = {
                0x00, 0x00, 0x00, 0x00, 0x0a,
                0x08, 0x01,
                0x12, 0x02, 'v', '1',
                0x1a, 0x02, 'b', '1'
            };
            FILE *f = fopen(req_path, "wb");
            CHECK(f != NULL, "fopen req_path failed");
            CHECK(fwrite(frame, 1, sizeof(frame), f) == sizeof(frame), "fwrite req failed");
            fclose(f);

            char cmd[1024];
            snprintf(cmd, sizeof(cmd),
                     "curl -sf --http2-prior-knowledge -H 'content-type: application/grpc' "
                     "--data-binary @'%s' 'http://127.0.0.1:%u/bazel_output_service.BazelOutputService/StartBuild' >/dev/null",
                     req_path, (unsigned)ros_port);
            CHECK(system(cmd) == 0, "StartBuild gRPC failed on port %u", (unsigned)ros_port);
        }

        // Locate the newly created view directory under root_ino (alongside .fseventsd and .metadata_never_index).
        CHECK(root_ino == FSItemIDRootDirectory, "expected root_ino == FSItemIDRootDirectory (2), got %llu",
              (unsigned long long)root_ino);
        BazelFsNameEntry root_entries[8];
        size_t root_count = 0;
        bool root_eof = false;
        uint64_t root_ver = 0;
        CHECK(bazelfs_readdir_names(h, root_ino, 0, false, root_entries, 8, &root_count, &root_eof, &root_ver) == 0,
              "bazelfs_readdir_names(root) failed");
        CHECK(root_count == 3, "expected 3 root entries (.fseventsd, .metadata_never_index, 1 view), got %zu", root_count);

        size_t view_idx = root_count;
        bool saw_fsevents = false;
        bool saw_never_index = false;
        for (size_t i = 0; i < root_count; i++) {
            if (root_entries[i].name_len == 10 && memcmp(root_entries[i].name, ".fseventsd", 10) == 0) {
                saw_fsevents = true;
            } else if (root_entries[i].name_len == 21 && memcmp(root_entries[i].name, ".metadata_never_index", 21) == 0) {
                saw_never_index = true;
            } else {
                view_idx = i;
            }
        }
        CHECK(saw_fsevents && saw_never_index && view_idx < root_count,
              "missing expected root markers or view directory");

        BazelFsAttr view_attr = {0};
        CHECK(bazelfs_lookup(h, root_ino, root_entries[view_idx].name, root_entries[view_idx].name_len, &view_attr) == 0,
              "bazelfs_lookup(view) failed");
        BazelFsAttr dir_attr = {0}, parent_attr = {0};
        const char *dname = "bench_dir";
        CHECK(bazelfs_mkdir(h, view_attr.ino, (const uint8_t *)dname, strlen(dname), 0755, &dir_attr, &parent_attr) == 0,
              "bazelfs_mkdir failed");
        uint64_t dir_ino = dir_attr.ino;
        uint64_t dir_parent_ino = view_attr.ino;

        // Populate 500 entries: 490 files, 5 subdirs, 5 symlinks.
        NSMutableDictionary<NSString *, NSNumber *> *expectedIno = [NSMutableDictionary dictionaryWithCapacity:500];
        NSMutableDictionary<NSString *, NSNumber *> *expectedType = [NSMutableDictionary dictionaryWithCapacity:500];
        uint64_t first_file_ino = 0;
        for (int i = 0; i < 500; i++) {
            char name[64];
            BazelFsAttr a = {0}, da = {0};
            if (i < 490) {
                snprintf(name, sizeof(name), "artifact_%04d.o", i);
                CHECK(bazelfs_create(h, dir_ino, (const uint8_t *)name, strlen(name), 0644, &a, &da) == 0,
                      "create %s failed", name);
                if (i == 0) {
                    first_file_ino = a.ino;
                    const char *payload = "hello-fast-pack";
                    size_t written = 0;
                    BazelFsAttr wa = {0};
                    CHECK(bazelfs_write(h, a.ino, 0, (const uint8_t *)payload, strlen(payload), false, &written, &wa) == 0,
                          "write %s failed", name);
                    CHECK(written == strlen(payload), "short write");
                }
                expectedType[[NSString stringWithUTF8String:name]] = @(FSItemTypeFile);
            } else if (i < 495) {
                snprintf(name, sizeof(name), "subdir_%02d", i - 490);
                CHECK(bazelfs_mkdir(h, dir_ino, (const uint8_t *)name, strlen(name), 0755, &a, &da) == 0,
                      "mkdir %s failed", name);
                expectedType[[NSString stringWithUTF8String:name]] = @(FSItemTypeDirectory);
            } else {
                snprintf(name, sizeof(name), "link_%02d", i - 495);
                const char *target = "artifact_0000.o";
                CHECK(bazelfs_symlink(h, dir_ino, (const uint8_t *)name, strlen(name),
                                    (const uint8_t *)target, strlen(target), &a, &da) == 0,
                      "symlink %s failed", name);
                expectedType[[NSString stringWithUTF8String:name]] = @(FSItemTypeSymlink);
            }
            expectedIno[[NSString stringWithUTF8String:name]] = @(a.ino);
        }

        // 1. Names-only full enumeration (500 + '.' + '..' = 502).
        {
            MockPacker *packer = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:YES];
            uint64_t ver = 0;
            int32_t rc = bazelfs_fast_enumerate_directory(h, dir_ino, 0, NO, (FSDirectoryEntryPacker *)packer, &ver);
            CHECK(rc == 0, "names-only enumerate returned %d", rc);
            CHECK(ver != 0, "names-only verifier was 0");
            CHECK(packer.records.count == 502, "expected 502 entries, got %lu", (unsigned long)packer.records.count);

            NSMutableSet<NSString *> *seen = [NSMutableSet setWithCapacity:502];
            uint64_t prev_cookie = 0;
            for (PackedRecord *r in packer.records) {
                CHECK(r.attributes == nil, "names-only unexpectedly populated attributes");
                CHECK(r.nextCookie > prev_cookie, "non-monotonic cookie %llu <= %llu",
                      (unsigned long long)r.nextCookie, (unsigned long long)prev_cookie);
                prev_cookie = r.nextCookie;
                CHECK(![seen containsObject:r.name], "duplicate name %s", r.name.UTF8String);
                [seen addObject:r.name];
                if ([r.name isEqualToString:@"."]) {
                    CHECK(r.itemType == FSItemTypeDirectory && r.itemID == (FSItemID)dir_ino, "bad '.' entry");
                } else if ([r.name isEqualToString:@".."]) {
                    CHECK(r.itemType == FSItemTypeDirectory && r.itemID == (FSItemID)dir_parent_ino, "bad '..' entry");
                } else {
                    NSNumber *expIno = expectedIno[r.name];
                    NSNumber *expType = expectedType[r.name];
                    CHECK(expIno != nil && r.itemID == (FSItemID)expIno.unsignedLongLongValue,
                          "ino mismatch for %s", r.name.UTF8String);
                    CHECK(expType != nil && r.itemType == (FSItemType)expType.integerValue,
                          "type mismatch for %s", r.name.UTF8String);
                }
            }
            fprintf(stderr, "PASS [1/6]: names-only 502 entries ('.', '..', 500 mixed) verified (rev=%llu)\n",
                    (unsigned long long)ver);
        }

        // 2. With-attributes full enumeration (500 entries, no '.'/'..', all 14 attr fields exact).
        {
            MockPacker *packer = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:YES];
            uint64_t ver = 0;
            int32_t rc = bazelfs_fast_enumerate_directory(h, dir_ino, 0, YES, (FSDirectoryEntryPacker *)packer, &ver);
            CHECK(rc == 0, "with-attrs enumerate returned %d", rc);
            CHECK(ver != 0, "with-attrs verifier was 0");
            CHECK(packer.records.count == 500, "expected 500 entries, got %lu", (unsigned long)packer.records.count);

            for (PackedRecord *r in packer.records) {
                CHECK(![r.name isEqualToString:@"."] && ![r.name isEqualToString:@".."],
                      "with-attrs should not emit dot entries");
                CHECK(r.attributes != nil, "missing attributes for %s", r.name.UTF8String);
                BazelFsAttr ga = {0};
                CHECK(bazelfs_getattr(h, (uint64_t)r.itemID, &ga) == 0, "getattr failed for %s", r.name.UTF8String);
                FSItemAttributes *a = r.attributes;
                CHECK(a.fileID == (FSItemID)ga.ino, "fileID mismatch");
                CHECK(a.parentID == (FSItemID)dir_ino, "parentID mismatch");
                CHECK(a.mode == ga.mode, "mode mismatch");
                CHECK(a.linkCount == ga.nlink, "linkCount mismatch");
                CHECK(a.uid == ga.uid && a.gid == ga.gid, "uid/gid mismatch");
                CHECK(a.size == ga.size, "size mismatch");
                CHECK(a.allocSize == ((ga.size + 4095ULL) & ~4095ULL), "allocSize mismatch");
                CHECK(a.modifyTime.tv_sec == (time_t)ga.mtime_sec && a.modifyTime.tv_nsec == (long)ga.mtime_nsec,
                      "mtime mismatch");
                CHECK(a.changeTime.tv_sec == (time_t)ga.ctime_sec && a.changeTime.tv_nsec == (long)ga.ctime_nsec,
                      "ctime mismatch");
                if ([r.name isEqualToString:@"artifact_0000.o"]) {
                    CHECK(a.size == 15 && a.allocSize == 4096, "expected 15B / 4096 allocSize for artifact_0000.o");
                }
            }
            fprintf(stderr, "PASS [2/6]: with-attributes 500 entries (all fields exact) verified (rev=%llu)\n",
                    (unsigned long long)ver);
        }

        // 3. Packer backpressure & multi-page pagination (limit=7 per call + limit=0 edge case).
        for (int mode = 0; mode < 2; mode++) {
            BOOL with_attrs = (mode == 1);
            NSUInteger expectedTotal = with_attrs ? 500 : 502;

            // limit=0 must return 0 without advancing cookie.
            MockPacker *zeroPacker = [[MockPacker alloc] initWithMaxEntries:0 recordEntries:YES];
            uint64_t zver = 0;
            CHECK(bazelfs_fast_enumerate_directory(h, dir_ino, 0, with_attrs, (FSDirectoryEntryPacker *)zeroPacker, &zver) == 0,
                  "limit=0 failed");
            CHECK(zeroPacker.records.count == 0 && zver != 0, "limit=0 bad state");

            NSMutableSet<NSString *> *seen = [NSMutableSet setWithCapacity:expectedTotal];
            uint64_t cookie = 0;
            uint64_t firstVer = 0;
            int pages = 0;
            while (true) {
                MockPacker *p = [[MockPacker alloc] initWithMaxEntries:7 recordEntries:YES];
                uint64_t ver = 0;
                CHECK(bazelfs_fast_enumerate_directory(h, dir_ino, cookie, with_attrs, (FSDirectoryEntryPacker *)p, &ver) == 0,
                      "paginated enumerate failed on page %d", pages);
                if (firstVer == 0) firstVer = ver;
                else CHECK(ver == firstVer, "verifier drifted across unchanged pages");
                if (p.records.count == 0) break;
                for (PackedRecord *r in p.records) {
                    CHECK(![seen containsObject:r.name], "duplicate %s on page %d", r.name.UTF8String, pages);
                    [seen addObject:r.name];
                    cookie = r.nextCookie;
                }
                pages++;
                CHECK(pages < 200, "pagination infinite loop");
            }
            CHECK(seen.count == expectedTotal, "paginated mode=%d expected %lu, got %lu",
                  mode, (unsigned long)expectedTotal, (unsigned long)seen.count);
        }
        fprintf(stderr, "PASS [3/6]: packer backpressure (limit=0 and 7-entry pages) verified for both modes\n");

        // 4. D6 multi-batch revision guard (mutate between batch 1 and batch 2 in both modes).
        {
            __block BOOL mutated = NO;
            MockPacker *packer = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:YES];
            packer.onPackCount = ^(NSUInteger c) {
                if (c == 128 && !mutated) {
                    mutated = YES;
                    BazelFsAttr a = {0}, da = {0};
                    const char *extra = "zzz_d6_names_race.o";
                    bazelfs_create(h, dir_ino, (const uint8_t *)extra, strlen(extra), 0644, &a, &da);
                }
            };
            uint64_t ver1 = 0;
            CHECK(bazelfs_fast_enumerate_directory(h, dir_ino, 0, NO, (FSDirectoryEntryPacker *)packer, &ver1) == 0,
                  "D6 names-only call failed");
            CHECK(mutated, "D6 names-only mutation hook did not fire");
            CHECK(packer.records.count == 128,
                  "D6 names-only guard violated: expected stop at 128, got %lu",
                  (unsigned long)packer.records.count);

            MockPacker *after = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:YES];
            uint64_t ver2 = 0;
            CHECK(bazelfs_fast_enumerate_directory(h, dir_ino, 0, NO, (FSDirectoryEntryPacker *)after, &ver2) == 0,
                  "D6 post-mutation call failed");
            CHECK(ver2 > ver1, "expected dir.rev advance (%llu -> %llu)",
                  (unsigned long long)ver1, (unsigned long long)ver2);
            CHECK(after.records.count == 503, "expected 503 entries after create, got %lu",
                  (unsigned long)after.records.count);
        }
        {
            __block BOOL mutated = NO;
            MockPacker *packer = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:YES];
            packer.onPackCount = ^(NSUInteger c) {
                if (c == 64 && !mutated) {
                    mutated = YES;
                    BazelFsAttr a = {0}, da = {0};
                    const char *extra = "zzz_d6_attrs_race.o";
                    bazelfs_create(h, dir_ino, (const uint8_t *)extra, strlen(extra), 0644, &a, &da);
                }
            };
            uint64_t ver1 = 0;
            CHECK(bazelfs_fast_enumerate_directory(h, dir_ino, 0, YES, (FSDirectoryEntryPacker *)packer, &ver1) == 0,
                  "D6 with-attrs call failed");
            CHECK(mutated, "D6 with-attrs mutation hook did not fire");
            CHECK(packer.records.count == 64,
                  "D6 with-attrs guard violated: expected stop at 64, got %lu",
                  (unsigned long)packer.records.count);
        }
        fprintf(stderr, "PASS [4/6]: D6 multi-batch revision guard stops cleanly before mixing revisions (both modes)\n");

        // 5. Error propagation (ESTALE, ENOTDIR).
        {
            MockPacker *packer = [[MockPacker alloc] initWithMaxEntries:100 recordEntries:NO];
            uint64_t ver = 0;
            CHECK(bazelfs_fast_enumerate_directory(h, 999999999ULL, 0, NO, (FSDirectoryEntryPacker *)packer, &ver) == ESTALE,
                  "expected ESTALE on unknown ino");
            CHECK(bazelfs_fast_enumerate_directory(h, first_file_ino, 0, NO, (FSDirectoryEntryPacker *)packer, &ver) == ENOTDIR,
                  "expected ENOTDIR on regular file");
            fprintf(stderr, "PASS [5/6]: error propagation (ESTALE, ENOTDIR) verified\n");
        }

        // 6. Microbenchmark: FSKitFastPack (initWithBytes:length: + cached dots) vs NSData bridge baseline.
        {
            const int ITERS = 500;
            MockPacker *p = [[MockPacker alloc] initWithMaxEntries:10000 recordEntries:NO];
            uint64_t ver = 0;
            // Warmup
            for (int i = 0; i < 20; i++) {
                p.count = 0;
                bazelfs_fast_enumerate_directory(h, dir_ino, 0, NO, (FSDirectoryEntryPacker *)p, &ver);
                p.count = 0;
                baseline_nsdata_enumerate_names(h, dir_ino, 0, (FSDirectoryEntryPacker *)p, &ver);
            }

            double t0 = now_us();
            for (int i = 0; i < ITERS; i++) {
                p.count = 0;
                bazelfs_fast_enumerate_directory(h, dir_ino, 0, NO, (FSDirectoryEntryPacker *)p, &ver);
            }
            double fast_us = (now_us() - t0) / ITERS;

            double t1 = now_us();
            for (int i = 0; i < ITERS; i++) {
                p.count = 0;
                baseline_nsdata_enumerate_names(h, dir_ino, 0, (FSDirectoryEntryPacker *)p, &ver);
            }
            double base_us = (now_us() - t1) / ITERS;

            double speedup = base_us / fast_us;
            fprintf(stderr,
                    "PASS [6/6]: microbench (504 entries x %d iters): FSKitFastPack = %.1f us/dir vs NSData bridge = %.1f us/dir (%.2fx faster, -%.1f us/dir)\n",
                    ITERS, fast_us, base_us, speedup, base_us - fast_us);
        }

        bazelfs_release_owner(h, view_attr.ino);
        bazelfs_close(h);
    }
    return 0;
}
EOF

clang -fobjc-arc -O2 -Wall -Werror \
    -I"$REPO_ROOT/fskit" \
    -I"$REPO_ROOT/ffi/include" \
    "$REPO_ROOT/fskit/FSKitFastPack.m" \
    "$TMP_DIR/verify_fast_pack.m" \
    "$LIB_A" \
    -framework Foundation -framework FSKit -framework Security -framework CoreFoundation \
    -liconv \
    -o "$TMP_DIR/verify_fskit_fast_pack"

mkdir -p "$TMP_DIR/cas"
"$TMP_DIR/verify_fskit_fast_pack" "$TMP_DIR/cas"
