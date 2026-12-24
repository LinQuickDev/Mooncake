#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/standby_metadata_store.h"
#include "types.h"
#include "vsegment/vsegment_manager.h"

namespace mooncake {

class HotStandbyService;
class BatchOpLogSnapshotCapture;
class SnapshotObjectStore;

struct BatchOpLogSnapshotMaterializedData {
    uint64_t last_included_seq{0};
    uint64_t last_included_batch_id{0};
    ViewVersionId producer_view_version{0};
    std::vector<StandbySegmentInfo> segments;
    WeightMetadataSnapshot weight_metadata;
    ObjectReplicaSnapshot object_storage;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegment_partitions;
};

class BatchOpLogSnapshotWriter {
   public:
    explicit BatchOpLogSnapshotWriter(SnapshotObjectStore& object_store)
        : object_store_(object_store) {}

    tl::expected<std::string, std::string> Write(
        HotStandbyService& standby, BatchOpLogSnapshotCapture& capture,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms);

    // Encodes and uploads an already-materialized stream state (used by the
    // per-master stream compactor) with the exact same format as Write.
    tl::expected<std::string, std::string> WriteMaterialized(
        const BatchOpLogSnapshotMaterializedData& data,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms,
        std::function<bool(size_t, std::vector<StandbyObjectEntry>&)>
            next_chunk,
        std::function<bool()> chunk_done, std::function<bool()> cancelled = {});

   private:
    tl::expected<std::string, std::string> WriteImpl(
        uint64_t last_included_seq, uint64_t last_included_batch_id,
        ViewVersionId producer_view_version,
        const std::vector<StandbySegmentInfo>& segments,
        const WeightMetadataSnapshot& weight_metadata,
        const ObjectReplicaSnapshot& object_storage,
        const std::vector<vsegment::PartitionVSegmentSnapshot>&
            vsegment_partitions,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms,
        const std::function<bool(size_t, std::vector<StandbyObjectEntry>&)>&
            next_chunk,
        const std::function<bool()>& chunk_done,
        const std::function<void()>& end_capture,
        const std::function<bool()>& cancelled);

    SnapshotObjectStore& object_store_;
};

}  // namespace mooncake
