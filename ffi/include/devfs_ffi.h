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
    uint64_t ino;
    uint64_t cookie;
    uint32_t ftype;
    uint32_t name_len;
    uint8_t name[256];
} DevFsDirEntry;

/* Lifecycle */
DevFsHandle *devfs_open(const char *cas_root, uint32_t uid, uint32_t gid);
/* Opens a DevFsHandle backed by a real REv2 TLS ByteStream fetcher + in-process Bazel ROS gRPC server. */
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
typedef void (*DevFsMutationHook)(void *ctx, uint64_t dir_ino, uint64_t replaced_ino);
void devfs_set_mutation_hook(DevFsHandle *h, DevFsMutationHook hook, void *ctx);

void devfs_close(DevFsHandle *h);
uint64_t devfs_root_ino(const DevFsHandle *h);

/* Project a writable view with `file_count` lazy immutable files of `file_size` bytes each (for workspace/benchmarking). */
int32_t devfs_project_demo_view(DevFsHandle *h, const char *name, uint32_t file_count, uint32_t file_size, bool writable, uint64_t *out_view_id);
int32_t devfs_drop_view(DevFsHandle *h, uint64_t view_id);

/* Core VFS ops -> returns 0 on success or POSIX errno (ENOENT, EROFS, EEXIST, etc.) */
int32_t devfs_getattr(const DevFsHandle *h, uint64_t ino, DevFsAttr *out_attr);
int32_t devfs_setattr(const DevFsHandle *h, uint64_t ino,
                      bool set_mode, uint32_t mode,
                      bool set_size, uint64_t size,
                      bool set_mtime, uint32_t mtime_sec, uint32_t mtime_nsec,
                      DevFsAttr *out_attr);
int32_t devfs_lookup(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, DevFsAttr *out_attr);
int32_t devfs_create(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, DevFsAttr *out_attr);
int32_t devfs_mkdir(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, uint32_t mode, DevFsAttr *out_attr);
int32_t devfs_symlink(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, const uint8_t *target, size_t target_len, DevFsAttr *out_attr);
int32_t devfs_readlink(const DevFsHandle *h, uint64_t ino, uint8_t *buf, size_t cap, size_t *out_len);
int32_t devfs_remove(const DevFsHandle *h, uint64_t dir_ino, const uint8_t *name, size_t name_len, bool is_dir, DevFsAttr *out_dir_attr);
int32_t devfs_rename(const DevFsHandle *h, uint64_t from_dir, const uint8_t *from_name, size_t from_len, uint64_t to_dir, const uint8_t *to_name, size_t to_len);
int32_t devfs_read(const DevFsHandle *h, uint64_t ino, uint64_t offset, uint8_t *buf, size_t len, size_t *out_read, DevFsAttr *out_attr);
int32_t devfs_write(const DevFsHandle *h, uint64_t ino, uint64_t offset, const uint8_t *buf, size_t len, size_t *out_written, DevFsAttr *out_attr);
int32_t devfs_readdir(const DevFsHandle *h, uint64_t dir_ino, uint64_t cookie, DevFsDirEntry *out_entries, size_t max_entries, size_t *out_count, bool *out_eof);

/* Returns true if reading `ino` will NOT block on a remote network fetch (dirty or cached locally). */
bool devfs_is_read_local(const DevFsHandle *h, uint64_t ino);

/* Native xattr digest lookup for Bazel `--unix_digest_hash_attribute_name=devfs.sha256` (O(1), zero reads!) */
int32_t devfs_get_digest_xattr(const DevFsHandle *h, uint64_t ino, uint8_t out_sha256[32]);

/* Unsandboxed host VFS-coherent ROS proxy + Prometheus Golden-4 metrics HTTP server on `metrics_port`. */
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
