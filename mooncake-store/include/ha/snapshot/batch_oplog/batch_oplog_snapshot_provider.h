#pragma once

#include <chrono>
#include <memory>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/snapshot/batch_oplog/snapshot_version_guard.h"
#include "ha/standby_metadata_store.h"
#include "types.h"
#include "vsegment/vsegment_manager.h"

namespace mooncake {

class HaKvBackend;
class OpLogApplier;
class SnapshotObjectStore;
struct DurablePrefix;

struct BatchOpLogSnapshotRestoreResult {
    uint64_t last_included_seq{0};
    uint64_t last_included_batch_id{0};
    uint64_t last_applied_seq{0};
    uint64_t last_applied_batch_id{0};
    ViewVersionId producer_view_version{0};
    ReplicaID max_replica_id{0};
    // VSegment partition state at last_applied_seq: the snapshot's v3 section
    // (if any) with the replayed suffix applied on top. The provider owns
    // VSegment replay during restore; callers install their own handler on a
    // supplied applier afterwards.
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegment_partitions{};
    // True iff the baseline came from a snapshot pointer; false when this
    // provider replayed complete OpLog history from the stream beginning.
    bool from_snapshot{false};
};

// Optional opt-in hooks for callers that need progress-based budgets and
// in-place retry of transient OpLog poll errors. When on_progress is empty,
// RestoreBaseline keeps its original fail-fast behavior on transient polls.
// on_progress reports a monotonically non-decreasing position within one
// baseline path identified by path_key ("snap:<snapshot_id>" or "full"); the
// caller owns cross-attempt high-water comparison per path_key.
struct BatchOpLogSnapshotRestoreHooks {
    std::function<void(const std::string& path_key, uint64_t position)>
        on_progress;
    std::function<void(std::chrono::milliseconds)> retry_sleep;
};

// Restores the new batch-OpLog snapshot format into caller-owned temporary
// state. Legacy catalog snapshots intentionally do not use this provider.
class BatchOpLogSnapshotProvider final {
   public:
    BatchOpLogSnapshotProvider(
        std::string cluster_id, HaKvBackend& backend,
        SnapshotObjectStore& object_store, std::string snapshot_root,
        std::string source_id = std::string(),
        std::shared_ptr<SnapshotVersionGuard> version_guard = nullptr,
        std::string lock_file_path = {});

    // When target_durable_prefix is non-null, suffix replay converges to that
    // fixed durable prefix instead of chasing newly arriving durable prefixes;
    // reported cursors equal target on success. Default (nullptr) is unchanged.
    tl::expected<BatchOpLogSnapshotRestoreResult, ErrorCode> RestoreBaseline(
        StandbyMetadataStore& metadata, StandbySegmentRegistry& registry,
        OpLogApplier* applier = nullptr, uint64_t minimum_snapshot_batch = 0,
        std::function<bool()> cancelled = {},
        const BatchOpLogSnapshotRestoreHooks& hooks = {},
        const DurablePrefix* target_durable_prefix = nullptr);

   private:
    std::string cluster_id_;
    HaKvBackend& backend_;
    SnapshotObjectStore& object_store_;
    std::string snapshot_root_;
    std::string source_id_;
    std::shared_ptr<SnapshotVersionGuard> version_guard_;
    std::string lock_file_path_;
};

}  // namespace mooncake
