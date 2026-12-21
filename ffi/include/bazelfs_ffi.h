#ifndef BAZELFS_FFI_H
#define BAZELFS_FFI_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct BazelFsHandle BazelFsHandle;

typedef struct BazelFsAttr {
    uint64_t ino;
    uint64_t parent_ino;
    uint32_t ftype;   /* 1=Reg, 2=Dir, 3=Symlink */
    uint32_t mode;
    uint32_t nlink;
    uint32_t uid;
    uint32_t gid;
    uint64_t size;
    int64_t  atime_sec;
    uint32_t atime_nsec;
    int64_t  mtime_sec;
    uint32_t mtime_nsec;
    int64_t  ctime_sec;
    uint32_t ctime_nsec;
    int64_t  btime_sec;
    uint32_t btime_nsec;
} BazelFsAttr;

typedef struct BazelFsDirEntry {
    uint64_t cookie;
    BazelFsAttr attr;
    uint32_t name_len;
    uint8_t name[256];
} BazelFsDirEntry;

typedef struct BazelFsNameEntry {
    uint64_t cookie;
    uint64_t ino;
    uint32_t ftype;   /* 1=Reg, 2=Dir, 3=Symlink */
    uint32_t name_len;
    uint8_t name[256];
} BazelFsNameEntry;

/* Lifecycle: opens a BazelFsHandle backed by REv2 TLS ByteStream fetcher + in-process Bazel ROS gRPC server. */
BazelFsHandle *bazelfs_open_with_ros(const char *cas_root,
                                 const char *mount_root,
                                 uint16_t ros_port,
                                 const char *remote_cache_uri,
                                 const char *header_key,
                                 const char *header_val,
                                 const char *tls_ca_path,
                                 uint32_t uid,
                                 uint32_t gid,
                                 uint16_t *out_ros_port);
typedef void (*BazelFsRevokeHook)(void *ctx, uint64_t replaced_ino);
void bazelfs_set_revoke_hook(BazelFsHandle *h, BazelFsRevokeHook hook, void *ctx);

void bazelfs_close(BazelFsHandle *h);
uint64_t bazelfs_root_ino(const BazelFsHandle *h);
void bazelfs_release_owner(const BazelFsHandle *h, uint64_t ino);

/* Core VFS ops -> returns 0 on success or POSIX errno (35 = EAGAIN when local_only needs hydration/lock) */
int32_t bazelfs_getattr(const BazelFsHandle *h, uint64_t ino, BazelFsAttr *out_attr);
int32_t bazelfs_setattr(const BazelFsHandle *h, uint64_t ino,
                      bool set_mode, uint32_t mode,
                      bool set_size, uint64_t size,
                      bool set_atime, int64_t atime_sec, uint32_t atime_nsec,
                      bool set_mtime, int64_t mtime_sec, uint32_t mtime_nsec,
                      bool local_only, BazelFsAttr *out_attr);
int32_t bazelfs_lookup(const BazelFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, BazelFsAttr *out_attr);
int32_t bazelfs_create(const BazelFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, BazelFsAttr *out_attr, BazelFsAttr *out_dir_attr);
int32_t bazelfs_mkdir(const BazelFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, BazelFsAttr *out_attr, BazelFsAttr *out_dir_attr);
int32_t bazelfs_symlink(const BazelFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, const uint8_t *target, size_t target_len, BazelFsAttr *out_attr, BazelFsAttr *out_dir_attr);
int32_t bazelfs_readlink(const BazelFsHandle *h, uint64_t ino, uint8_t *buf, size_t cap, size_t *out_len, BazelFsAttr *out_attr);
int32_t bazelfs_remove_expected(const BazelFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint64_t expected_ino, BazelFsAttr *out_target_attr, BazelFsAttr *out_dir_attr);
int32_t bazelfs_rename_expected(const BazelFsHandle *h,
                              uint64_t from_dir, const uint8_t *from_name, size_t from_len, uint64_t expected_src,
                              uint64_t to_dir, const uint8_t *to_name, size_t to_len, bool has_expected_dst, uint64_t expected_dst,
                              BazelFsAttr *out_item_attr, BazelFsAttr *out_src_dir_attr, BazelFsAttr *out_dst_dir_attr,
                              bool *out_has_replaced, BazelFsAttr *out_replaced_attr);
int32_t bazelfs_read(const BazelFsHandle *h, uint64_t ino, uint64_t offset, uint8_t *buf, size_t len, bool local_only, size_t *out_read, BazelFsAttr *out_attr);
int32_t bazelfs_write(const BazelFsHandle *h, uint64_t ino, uint64_t offset, const uint8_t *buf, size_t len, bool local_only, size_t *out_written, BazelFsAttr *out_attr);
int32_t bazelfs_readdir(const BazelFsHandle *h, uint64_t dir_ino, uint64_t cookie, BazelFsDirEntry *out_entries, size_t max_entries, size_t *out_count, bool *out_eof, uint64_t *out_verifier);
int32_t bazelfs_readdir_names(const BazelFsHandle *h, uint64_t dir_ino, uint64_t cookie, bool include_dots, BazelFsNameEntry *out_entries, size_t max_entries, size_t *out_count, bool *out_eof, uint64_t *out_verifier);

/* Telemetry & digest xattr */
void bazelfs_mark_writable_opened(const BazelFsHandle *h, uint64_t ino);
int32_t bazelfs_get_digest_xattr(const BazelFsHandle *h, uint64_t ino, uint8_t out_sha256[32]);
void bazelfs_record_revoke_error(const BazelFsHandle *h);

/* Unsandboxed host VFS-coherent ROS proxy + Prometheus Golden-4 metrics HTTP server */
int32_t bazelfs_run_ros_proxy(uint16_t listen_port,
                            uint16_t upstream_port,
                            const char *mount_root,
                            const char *cas_root,
                            uint16_t metrics_port,
                            uint16_t ext_metrics_port);

/* Extended host ROS proxy entrypoint with optional experimental local REAPI v2 cache (default off). */
int32_t bazelfs_run_ros_proxy_ex(uint16_t listen_port,
                               uint16_t upstream_port,
                               const char *mount_root,
                               const char *cas_root,
                               uint16_t metrics_port,
                               uint16_t ext_metrics_port,
                               bool experimental_local_reapi);

#ifdef __cplusplus
}
#endif

#endif /* BAZELFS_FFI_H */
