#import "FSKitFastPack.h"

static inline FSItemType bazelfs_to_fs_item_type(uint32_t ftype) {
    switch (ftype) {
        case 2: return FSItemTypeDirectory;
        case 3: return FSItemTypeSymlink;
        default: return FSItemTypeFile;
    }
}

static inline FSItemAttributes *bazelfs_to_fs_attributes(const BazelFsAttr *a) {
    FSItemAttributes *attrs = [[FSItemAttributes alloc] init];
    attrs.fileID = (FSItemID)a->ino;
    attrs.parentID = (a->ino == FSItemIDRootDirectory) ? FSItemIDParentOfRoot : (FSItemID)a->parent_ino;
    attrs.type = bazelfs_to_fs_item_type(a->ftype);
    attrs.mode = a->mode;
    attrs.linkCount = a->nlink;
    attrs.uid = a->uid;
    attrs.gid = a->gid;
    attrs.flags = 0;
    attrs.size = a->size;
    attrs.allocSize = (a->size + 4095ULL) & ~4095ULL;
    struct timespec ct = { .tv_sec = (time_t)a->ctime_sec, .tv_nsec = (long)a->ctime_nsec };
    struct timespec bt = { .tv_sec = (time_t)a->btime_sec, .tv_nsec = (long)a->btime_nsec };
    struct timespec at = { .tv_sec = (time_t)a->atime_sec, .tv_nsec = (long)a->atime_nsec };
    struct timespec mt = { .tv_sec = (time_t)a->mtime_sec, .tv_nsec = (long)a->mtime_nsec };
    struct timespec zero = { .tv_sec = 0, .tv_nsec = 0 };
    attrs.accessTime = at;
    attrs.modifyTime = mt;
    attrs.changeTime = ct;
    attrs.birthTime = bt;
    attrs.addedTime = bt;
    attrs.backupTime = zero;
    return attrs;
}

int32_t bazelfs_fast_enumerate_directory(
    const BazelFsHandle *handle,
    uint64_t dir_ino,
    uint64_t start_cookie,
    BOOL with_attributes,
    FSDirectoryEntryPacker *packer,
    uint64_t *out_verifier
) {
    static FSFileName *kDotName = nil;
    static FSFileName *kDotDotName = nil;
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        kDotName = [[FSFileName alloc] initWithBytes:"." length:1];
        kDotDotName = [[FSFileName alloc] initWithBytes:".." length:2];
    });

    uint64_t cur_cookie = start_cookie;
    uint64_t first_verifier = 0;

    if (!with_attributes) {
        BazelFsNameEntry entries[128];
        while (true) {
            size_t count = 0;
            bool eof = false;
            uint64_t batch_verifier = 1;
            int32_t rc = bazelfs_readdir_names(
                handle, dir_ino, cur_cookie, true, entries, 128, &count, &eof, &batch_verifier
            );
            if (rc != 0) {
                return rc;
            }
            if (first_verifier == 0) {
                first_verifier = batch_verifier;
            } else if (batch_verifier != first_verifier) {
                break;
            }
            if (count == 0) {
                break;
            }
            BOOL filled = NO;
            @autoreleasepool {
                for (size_t i = 0; i < count; i++) {
                    const BazelFsNameEntry *e = &entries[i];
                    FSFileName *fsName;
                    if (e->name_len == 1 && e->name[0] == '.') {
                        fsName = kDotName;
                    } else if (e->name_len == 2 && e->name[0] == '.' && e->name[1] == '.') {
                        fsName = kDotDotName;
                    } else {
                        fsName = [[FSFileName alloc] initWithBytes:(const char *)e->name length:(NSUInteger)e->name_len];
                    }
                    BOOL fits = [packer packEntryWithName:fsName
                                                 itemType:bazelfs_to_fs_item_type(e->ftype)
                                                   itemID:(FSItemID)e->ino
                                               nextCookie:(FSDirectoryCookie)e->cookie
                                               attributes:nil];
                    if (!fits) {
                        filled = YES;
                        break;
                    }
                    cur_cookie = e->cookie;
                }
            }
            if (filled || eof) {
                break;
            }
        }
        *out_verifier = (first_verifier == 0) ? 1 : first_verifier;
        return 0;
    }

    BazelFsDirEntry entries[64];
    while (true) {
        size_t count = 0;
        bool eof = false;
        uint64_t batch_verifier = 1;
        int32_t rc = bazelfs_readdir(
            handle, dir_ino, cur_cookie, entries, 64, &count, &eof, &batch_verifier
        );
        if (rc != 0) {
            return rc;
        }
        if (first_verifier == 0) {
            first_verifier = batch_verifier;
        } else if (batch_verifier != first_verifier) {
            break;
        }
        if (count == 0) {
            break;
        }
        BOOL filled = NO;
        @autoreleasepool {
            for (size_t i = 0; i < count; i++) {
                const BazelFsDirEntry *e = &entries[i];
                FSFileName *fsName = [[FSFileName alloc] initWithBytes:(const char *)e->name length:(NSUInteger)e->name_len];
                FSItemAttributes *attrs = bazelfs_to_fs_attributes(&e->attr);
                BOOL fits = [packer packEntryWithName:fsName
                                             itemType:bazelfs_to_fs_item_type(e->attr.ftype)
                                               itemID:(FSItemID)e->attr.ino
                                           nextCookie:(FSDirectoryCookie)e->cookie
                                           attributes:attrs];
                if (!fits) {
                    filled = YES;
                    break;
                }
                cur_cookie = e->cookie;
            }
        }
        if (filled || eof) {
            break;
        }
    }
    *out_verifier = (first_verifier == 0) ? 1 : first_verifier;
    return 0;
}
