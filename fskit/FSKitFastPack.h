#ifndef DEVFS_FSKIT_FAST_PACK_H
#define DEVFS_FSKIT_FAST_PACK_H

#import <Foundation/Foundation.h>
#import <FSKit/FSKit.h>
#include "../ffi/include/devfs_ffi.h"

NS_ASSUME_NONNULL_BEGIN

/// Packs directory entries directly from Rust FFI stack buffers into `FSDirectoryEntryPacker`
/// using `-[FSFileName initWithBytes:length:]` (eliminating per-entry Swift `Data`/`NSData`
/// bridging allocations, 280-byte struct copies, and `.`/`..` allocations).
/// Preserves D6 multi-batch revision consistency and reports live `dir.rev` via `out_verifier`.
int32_t devfs_fast_enumerate_directory(
    const DevFsHandle *handle,
    uint64_t dir_ino,
    uint64_t start_cookie,
    BOOL with_attributes,
    FSDirectoryEntryPacker *packer,
    uint64_t *out_verifier
);

NS_ASSUME_NONNULL_END

#endif /* DEVFS_FSKIT_FAST_PACK_H */
