#include "ha/snapshot/batch_oplog/snapshot_file_lock.h"

#include <cerrno>
#include <filesystem>
#include <system_error>
#include <utility>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ha/snapshot/object/snapshot_object_store.h"

namespace mooncake {

std::string BuildLocalStreamLockPath(SnapshotObjectStore& store,
                                     const std::string& snapshot_root) {
    if (snapshot_root.empty()) {
        return {};
    }
    auto base = store.LocalBasePath();
    if (!base || base->empty()) {
        return {};
    }
    return *base + "/" + snapshot_root + "/maintenance.lock";
}

SnapshotFlockGuard::~SnapshotFlockGuard() { Reset(); }

SnapshotFlockGuard::SnapshotFlockGuard(SnapshotFlockGuard&& other) noexcept
    : fd_(std::exchange(other.fd_, -1)) {}

SnapshotFlockGuard& SnapshotFlockGuard::operator=(
    SnapshotFlockGuard&& other) noexcept {
    if (this != &other) {
        Reset();
        fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
}

void SnapshotFlockGuard::Reset() noexcept {
    if (fd_ >= 0) {
        (void)::flock(fd_, LOCK_UN);
        (void)::close(fd_);
        fd_ = -1;
    }
}

ErrorCode SnapshotFlockGuard::AcquireShared(const std::string& lock_path,
                                            SnapshotFlockGuard& out) {
    out.Reset();
    if (lock_path.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }
    const std::filesystem::path parent =
        std::filesystem::path(lock_path).parent_path();
    std::error_code ec;
    std::filesystem::create_directories(parent, ec);
    // O_RDONLY (not O_RDWR): read-only users can lock an existing 0644 file
    // without needing write permission on the inode; O_CREAT covers the very
    // first creator. Linux flock(2) does not require write access on the fd.
    int fd = ::open(lock_path.c_str(), O_RDONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        // Never fall back to reading snapshot without holding the lock.
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    for (;;) {
        if (::flock(fd, LOCK_SH | LOCK_NB) == 0) {
            out.fd_ = fd;
            return ErrorCode::OK;
        }
        if (errno == EINTR) {
            continue;
        }
        // EWOULDBLOCK/EAGAIN (exclusive holder active) and any other flock
        // failure map to ETCD_OPERATION_ERROR -> retryable in recovery.
        (void)::close(fd);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
}

SnapshotFlockGuard::ExclusiveResult SnapshotFlockGuard::TryAcquireExclusive(
    const std::string& lock_path, SnapshotFlockGuard& out) {
    out.Reset();
    if (lock_path.empty()) {
        return ExclusiveResult::kError;
    }
    const std::filesystem::path parent =
        std::filesystem::path(lock_path).parent_path();
    std::error_code ec;
    std::filesystem::create_directories(parent, ec);
    int fd = ::open(lock_path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0644);
    if (fd < 0) {
        return ExclusiveResult::kError;
    }
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        const int err = errno;
        (void)::close(fd);
        if (err == EWOULDBLOCK || err == EAGAIN) {
            return ExclusiveResult::kBusy;
        }
        return ExclusiveResult::kError;
    }
    out.fd_ = fd;
    return ExclusiveResult::kAcquired;
}

}  // namespace mooncake
