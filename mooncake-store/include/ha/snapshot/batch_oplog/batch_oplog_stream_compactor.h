#pragma once

#include <condition_variable>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "ha/snapshot/batch_oplog/snapshot_version_guard.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class SnapshotMaintenanceLease;
class SnapshotObjectStore;

struct BatchOpLogStreamCompactorGcOptions {
    // Default OFF: in-process version guard cannot pin readers in other
    // processes that share the same snapshot directory/storage.
    bool enabled{false};
    size_t max_prefixes_per_round{8};
    std::shared_ptr<SnapshotVersionGuard> version_guard;
};

struct BatchOpLogStreamCompactorResourceOptions {
    size_t max_temporary_memory_bytes{4ULL * 1024 * 1024 * 1024};
    uint64_t max_restore_entries_per_second{100000};
};

struct BatchOpLogStreamCompactorPruningOptions {
    bool enabled{false};
    // Batches deleted per range delete. Each round is one etcd range delete
    // whose apply time grows with the key count, blocking every other etcd
    // apply for that long; small rounds keep each pause short while the
    // interval sets the pacing between them. The snapshots are validated
    // once per pruning cycle, not once per round.
    uint64_t max_batches_per_round{1000};
    std::chrono::milliseconds round_interval{100};
};

// Builds and publishes batch OpLog snapshots for one per-master OpLog stream
// on its owning (serving) master. Restores into private temporary state and
// deletes batches only when pruning is explicitly enabled after local
// snapshot persistence.
class BatchOpLogStreamCompactor {
   public:
    using LeaseFactory =
        std::function<std::unique_ptr<SnapshotMaintenanceLease>()>;

    BatchOpLogStreamCompactor(
        HaKvBackend& backend, SnapshotObjectStore& object_store,
        std::string cluster_id, std::string source_id,
        uint64_t snapshot_interval_seconds, size_t chunk_object_count,
        LeaseFactory lease_factory = {},
        const BatchOpLogStreamCompactorGcOptions& gc_options = {},
        const BatchOpLogStreamCompactorResourceOptions& resource_options = {},
        const BatchOpLogStreamCompactorPruningOptions& pruning_options = {});
    ~BatchOpLogStreamCompactor();

    BatchOpLogStreamCompactor(const BatchOpLogStreamCompactor&) = delete;
    BatchOpLogStreamCompactor& operator=(const BatchOpLogStreamCompactor&) =
        delete;

    void Start();
    void Stop();
    bool IsRunning() const;

    // Synchronous single compaction cycle (also driven by the worker thread).
    ErrorCode RunOnce();

   private:
    void SchedulerLoop();
    bool StopRequested() const;
    void WaitFor(std::chrono::milliseconds duration);
    void PrunePublishedSnapshots(const SnapshotMaintenanceLease& lease);

    HaKvBackend& backend_;
    SnapshotObjectStore& object_store_;
    std::string cluster_id_;
    std::string source_id_;
    std::string snapshot_root_;
    uint64_t snapshot_interval_seconds_;
    size_t chunk_object_count_;
    LeaseFactory lease_factory_;
    BatchOpLogStreamCompactorGcOptions gc_options_;
    BatchOpLogStreamCompactorResourceOptions resource_options_;
    BatchOpLogStreamCompactorPruningOptions pruning_options_;
    uint64_t last_pruned_floor_{0};

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::thread worker_;
    bool stop_requested_{false};
};

}  // namespace mooncake
