#ifndef BAZELFS_FSKIT_HASH_FIX_H
#define BAZELFS_FSKIT_HASH_FIX_H

#ifdef __cplusplus
extern "C" {
#endif

/// Returns 1 if the macOS 27.0 (`26A*`) `FSFileHandle -hash` SplitMix64 mixer is active, else 0.
int bazelfs_fskit_hash_fix_active(void);

#ifdef __cplusplus
}
#endif

#endif
