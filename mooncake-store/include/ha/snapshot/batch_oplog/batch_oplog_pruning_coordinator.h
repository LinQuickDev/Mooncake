#pragma once

#include <functional>
#include <string>

#include "ha/kv/ha_kv_backend.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class SnapshotObjectStore;
class SnapshotMaintenanceLease;

// Runs only after snapshot publication, under the same maintenance lease.
// The reader-visible floor always precedes batch deletion. Errors retain data
// and must not change the outcome of the already successful publication.
class BatchOpLogPruningCoordinator {
   public:
    BatchOpLogPruningCoordinator(HaKvBackend& backend,
                                 SnapshotObjectStore& object_store,
                                 std::string cluster_id,
                                 std::string snapshot_root,
                                 std::string source_id = {});

    ErrorCode Run(
        const SnapshotMaintenanceLease& lease,
        const std::function<bool()>& cancelled = {},
        uint64_t max_floor = UINT64_MAX,
        const std::vector<KvCompare>& fences = std::vector<KvCompare>{},
        bool delete_batches = true,
        uint64_t max_batches_per_round = UINT64_MAX,
        // The published snapshots are read and compared on every call. Set
        // to false only for follow-up rounds of the same pruning cycle, after
        // a first call validated the snapshot files under the same lease.
        bool validate_snapshots = true);

   private:
    HaKvBackend& backend_;
    SnapshotObjectStore& object_store_;
    std::string cluster_id_;
    std::string snapshot_root_;
    std::string source_id_;
};

}  // namespace mooncake
