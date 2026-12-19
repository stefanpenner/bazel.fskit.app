#ifndef DEVFS_FFI_H
#define DEVFS_FFI_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct DevFsHandle DevFsHandle;

typedef struct DevFsAttr {
    uint64_t ino;
    uint64_t parent_ino;
    uint32_t ftype;   /* 1=Reg, 2=Dir, 3=Symlink */
    uint32_t mode;
    uint32_t nlink;
    uint32_t uid;
    uint32_t gid;
    uint64_t size;
    uint32_t atime_sec;
    uint32_t atime_nsec;
    uint32_t mtime_sec;
    uint32_t mtime_nsec;
    uint32_t ctime_sec;
    uint32_t ctime_nsec;
} DevFsAttr;

typedef struct DevFsDirEntry {
    uint64_t cookie;
    DevFsAttr attr;
    uint32_t name_len;
    uint8_t name[256];
} DevFsDirEntry;

typedef struct DevFsNameEntry {
    uint64_t cookie;
    uint64_t ino;
    uint32_t ftype;   /* 1=Reg, 2=Dir, 3=Symlink */
    uint32_t name_len;
    uint8_t name[256];
} DevFsNameEntry;

/* Lifecycle: opens a DevFsHandle backed by REv2 TLS ByteStream fetcher + in-process Bazel ROS gRPC server. */
DevFsHandle *devfs_open_with_ros(const char *cas_root,
                                 const char *mount_root,
                                 uint16_t ros_port,
                                 const char *remote_cache_uri,
                                 const char *header_key,
                                 const char *header_val,
                                 const char *tls_ca_path,
                                 uint32_t uid,
                                 uint32_t gid,
                                 uint16_t *out_ros_port);
typedef void (*DevFsRevokeHook)(void *ctx, uint64_t replaced_ino);
void devfs_set_revoke_hook(DevFsHandle *h, DevFsRevokeHook hook, void *ctx);

void devfs_close(DevFsHandle *h);
uint64_t devfs_root_ino(const DevFsHandle *h);

/* Core VFS ops -> returns 0 on success or POSIX errno */
int32_t devfs_getattr(const DevFsHandle *h, uint64_t ino, DevFsAttr *out_attr);
int32_t devfs_setattr(const DevFsHandle *h, uint64_t ino,
                      bool set_mode, uint32_t mode,
                      bool set_size, uint64_t size,
                      bool set_mtime, uint32_t mtime_sec, uint32_t mtime_nsec,
                      DevFsAttr *out_attr);
int32_t devfs_setattr_local_only(const DevFsHandle *h, uint64_t ino,
                                 bool set_mode, uint32_t mode,
                                 bool set_size, uint64_t size,
                                 bool set_mtime, uint32_t mtime_sec, uint32_t mtime_nsec,
                                 DevFsAttr *out_attr);
int32_t devfs_lookup(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, DevFsAttr *out_attr);
int32_t devfs_create(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, DevFsAttr *out_attr, DevFsAttr *out_dir_attr);
int32_t devfs_mkdir(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, DevFsAttr *out_attr, DevFsAttr *out_dir_attr);
int32_t devfs_symlink(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, const uint8_t *target, size_t target_len, DevFsAttr *out_attr, DevFsAttr *out_dir_attr);
int32_t devfs_readlink(const DevFsHandle *h, uint64_t ino, uint8_t *buf, size_t cap, size_t *out_len, DevFsAttr *out_attr);
int32_t devfs_remove(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, bool is_dir, DevFsAttr *out_dir_attr);
int32_t devfs_remove_expected(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint64_t expected_ino, DevFsAttr *out_target_attr, DevFsAttr *out_dir_attr);
int32_t devfs_rename(const DevFsHandle *h, uint64_t from_dir, const uint8_t *from_name, size_t from_len, uint64_t to_dir, const uint8_t *to_name, size_t to_len);
int32_t devfs_rename_expected(const DevFsHandle *h,
                              uint64_t from_dir, const uint8_t *from_name, size_t from_len, uint64_t expected_src,
                              uint64_t to_dir, const uint8_t *to_name, size_t to_len, bool has_expected_dst, uint64_t expected_dst,
                              DevFsAttr *out_item_attr, DevFsAttr *out_src_dir_attr, DevFsAttr *out_dst_dir_attr,
                              bool *out_has_replaced, DevFsAttr *out_replaced_attr);
int32_t devfs_read(const DevFsHandle *h, uint64_t ino, uint64_t offset, uint8_t *buf, size_t len, size_t *out_read, DevFsAttr *out_attr);
int32_t devfs_read_local_only(const DevFsHandle *h, uint64_t ino, uint64_t offset, uint8_t *buf, size_t len, size_t *out_read, DevFsAttr *out_attr);
int32_t devfs_write(const DevFsHandle *h, uint64_t ino, uint64_t offset, const uint8_t *buf, size_t len, size_t *out_written, DevFsAttr *out_attr);
int32_t devfs_write_local_only(const DevFsHandle *h, uint64_t ino, uint64_t offset, const uint8_t *buf, size_t len, size_t *out_written, DevFsAttr *out_attr);
int32_t devfs_readdir(const DevFsHandle *h, uint64_t dir_ino, uint64_t cookie, DevFsDirEntry *out_entries, size_t max_entries, size_t *out_count, bool *out_eof);
int32_t devfs_readdir_names(const DevFsHandle *h, uint64_t dir_ino, uint64_t cookie, bool include_dots, DevFsNameEntry *out_entries, size_t max_entries, size_t *out_count, bool *out_eof, uint64_t *out_verifier);

/* O(1) fast-path checks & telemetry */
bool devfs_is_read_local(const DevFsHandle *h, uint64_t ino);
int32_t devfs_get_digest_xattr(const DevFsHandle *h, uint64_t ino, uint8_t out_sha256[32]);
void devfs_record_revoke_error(const DevFsHandle *h);

/* Unsandboxed host VFS-coherent ROS proxy + Prometheus Golden-4 metrics HTTP server */
int32_t devfs_run_ros_proxy(uint16_t listen_port,
                            uint16_t upstream_port,
                            const char *mount_root,
                            const char *cas_root,
                            uint16_t metrics_port,
                            uint16_t ext_metrics_port);

#ifdef __cplusplus
}
#endif

#endif /* DEVFS_FFI_H */
