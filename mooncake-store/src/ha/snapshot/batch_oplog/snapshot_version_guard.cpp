#include "ha/snapshot/batch_oplog/snapshot_version_guard.h"

namespace mooncake {

void SnapshotVersionGuard::PruneLocked() {
    if (entries_.size() < 64) {
        return;
    }
    for (auto it = entries_.begin(); it != entries_.end();) {
        if (it->second.expired()) {
            it = entries_.erase(it);
        } else {
            ++it;
        }
    }
}

std::shared_ptr<SnapshotVersionGuard::Entry> SnapshotVersionGuard::GetEntry(
    const std::string& snapshot_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    PruneLocked();
    auto it = entries_.find(snapshot_id);
    if (it != entries_.end()) {
        if (auto existing = it->second.lock()) {
            return existing;
        }
    }
    auto entry = std::make_shared<Entry>();
    entries_[snapshot_id] = entry;
    return entry;
}

SnapshotVersionGuard::SharedPin SnapshotVersionGuard::AcquireShared(
    const std::string& snapshot_id) {
    auto entry = GetEntry(snapshot_id);
    std::shared_lock<std::shared_mutex> lock(entry->mutex);
    return SharedPin(std::move(lock), std::move(entry));
}

SnapshotVersionGuard::ExclusivePin SnapshotVersionGuard::TryAcquireExclusive(
    const std::string& snapshot_id) {
    auto entry = GetEntry(snapshot_id);
    std::unique_lock<std::shared_mutex> lock(entry->mutex, std::try_to_lock);
    if (!lock.owns_lock()) {
        return ExclusivePin{};
    }
    return ExclusivePin(std::move(lock), std::move(entry));
}

}  // namespace mooncake
