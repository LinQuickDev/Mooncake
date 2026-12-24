#pragma once

#include <string>

#include "types.h"

namespace mooncake {

class SnapshotObjectStore;

// Stable per-stream lock file path on a local filesystem object store:
// <local_base>/<stream_root>/maintenance.lock — a sibling of batch-oplog/ and
// never inside GC's <stream_root>/batch-oplog/ candidate scan prefix.
// Returns empty string when store is not local-backed (or root empty).
std::string BuildLocalStreamLockPath(SnapshotObjectStore& store,
                                     const std::string& snapshot_root);

// RAII flock(2) guard owning a separately opened fd. Never unlinks the lock
// file; Reset unlocks and closes fd so the stable inode remains on disk.
class SnapshotFlockGuard {
   public:
    SnapshotFlockGuard() = default;
    ~SnapshotFlockGuard();
    SnapshotFlockGuard(SnapshotFlockGuard&& other) noexcept;
    SnapshotFlockGuard& operator=(SnapshotFlockGuard&& other) noexcept;
    SnapshotFlockGuard(const SnapshotFlockGuard&) = delete;
    SnapshotFlockGuard& operator=(const SnapshotFlockGuard&) = delete;

    bool holds_lock() const { return fd_ >= 0; }
    void Reset() noexcept;

    // Non-blocking LOCK_SH | LOCK_NB (EINTR-safe on EINTR only) for readers.
    // Opens existing lock file O_RDONLY (read-only users do not need write
    // permission on file; O_CREAT only if file not yet present). Returns
    // ErrorCode::OK on lock acquired; on contention (EWOULDBLOCK/EAGAIN) or
    // open/lock error returns ErrorCode::ETCD_OPERATION_ERROR (mapped as
    // retryable in MasterService recovery). Never proceeds without a lock.
    static ErrorCode AcquireShared(const std::string& lock_path,
                                   SnapshotFlockGuard& out);

    enum class ExclusiveResult { kAcquired, kBusy, kError };
    // Non-blocking LOCK_EX | LOCK_NB for reclamation. kBusy means another
    // reader/writer currently holds the lock (caller skips, not an error).
    static ExclusiveResult TryAcquireExclusive(const std::string& lock_path,
                                               SnapshotFlockGuard& out);

   private:
    explicit SnapshotFlockGuard(int fd) : fd_(fd) {}
    int fd_{-1};
};

}  // namespace mooncake
