#pragma once

#include <cstdint>
#include <string>
#include <optional>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake::ha {

inline constexpr uint32_t kBatchOpLogSnapshotSchemaVersion = 1;
inline constexpr char kBatchOpLogSnapshotFormat[] =
    "standby-oplog-materialized/v1";
inline constexpr uint32_t kBatchOpLogWeightSnapshotSchemaVersion = 2;
inline constexpr char kBatchOpLogWeightSnapshotFormat[] =
    "standby-oplog-materialized/v2";
inline constexpr uint32_t kBatchOpLogObjectSnapshotSchemaVersion = 3;
inline constexpr char kBatchOpLogObjectSnapshotFormat[] =
    "standby-oplog-materialized/v3";
// v4 is a superset of v3: the weight and object_storage sections stay
// optional and the manifest additionally carries the mandatory
// vsegment_partitions artifact. Only v4 manifests may carry the
// vsegment_partitions descriptor.
inline constexpr uint32_t kBatchOpLogVSegmentSnapshotSchemaVersion = 4;
inline constexpr char kBatchOpLogVSegmentSnapshotFormat[] =
    "standby-oplog-materialized/v4";

struct BatchOpLogSnapshotDescriptor {
    uint32_t schema_version{kBatchOpLogSnapshotSchemaVersion};
    std::string snapshot_format{kBatchOpLogSnapshotFormat};
    std::string snapshot_id;
    uint64_t last_included_seq{0};
    uint64_t last_included_batch_id{0};
    ViewVersionId producer_view_version{0};
    std::string manifest_key;
    uint64_t manifest_size{0};
    uint32_t manifest_crc32c{0};
    int64_t created_at_ms{0};
};

struct BatchOpLogSnapshotObjectDescriptor {
    std::string key;
    uint64_t stored_size{0};
    uint32_t crc32c{0};
};

struct BatchOpLogSnapshotChunkDescriptor {
    uint64_t chunk_index{0};
    std::string key;
    uint64_t object_count{0};
    uint64_t stored_size{0};
    uint32_t crc32c{0};
};

struct BatchOpLogSnapshotManifest {
    uint32_t schema_version{kBatchOpLogSnapshotSchemaVersion};
    std::string snapshot_format{kBatchOpLogSnapshotFormat};
    std::string snapshot_id;
    uint64_t last_included_seq{0};
    uint64_t last_included_batch_id{0};
    ViewVersionId producer_view_version{0};
    BatchOpLogSnapshotObjectDescriptor segments;
    std::vector<BatchOpLogSnapshotChunkDescriptor> object_chunks;
    std::optional<BatchOpLogSnapshotObjectDescriptor> weight_metadata;
    std::optional<BatchOpLogSnapshotObjectDescriptor> object_storage;
    std::optional<BatchOpLogSnapshotObjectDescriptor> vsegment_partitions;
};

std::string EncodeBatchOpLogSnapshotDescriptor(
    const BatchOpLogSnapshotDescriptor& descriptor);
tl::expected<BatchOpLogSnapshotDescriptor, std::string>
DecodeBatchOpLogSnapshotDescriptor(std::string_view value);

std::string EncodeBatchOpLogSnapshotManifest(
    const BatchOpLogSnapshotManifest& manifest);
tl::expected<BatchOpLogSnapshotManifest, std::string>
DecodeBatchOpLogSnapshotManifest(std::string_view value);

std::string BuildBatchOpLogSnapshotId(uint64_t last_included_batch_id,
                                      int64_t maintenance_lease_id);
// source_id namespaces snapshot paths per OpLog stream. When empty, every
// path below is byte-identical to the legacy cluster-level snapshot layout.
std::string BuildBatchOpLogSnapshotRoot(const std::string& cluster_id,
                                        std::string_view source_id = {});

std::string BuildBatchOpLogSnapshotMaintenanceKey(
    const std::string& cluster_id, std::string_view source_id = {});
std::string BuildBatchOpLogSnapshotLatestKey(const std::string& cluster_id,
                                             std::string_view source_id = {});
std::string BuildBatchOpLogSnapshotFallbackKey(const std::string& cluster_id,
                                               std::string_view source_id = {});
std::string BuildBatchOpLogSnapshotCompactionFloorKey(
    const std::string& cluster_id, std::string_view source_id = {});

std::string BuildBatchOpLogSnapshotArtifactPrefix(
    const std::string& snapshot_root, std::string_view snapshot_id);
std::string BuildBatchOpLogSnapshotDescriptorKey(
    const std::string& snapshot_root, std::string_view snapshot_id);
std::string BuildBatchOpLogSnapshotManifestKey(const std::string& snapshot_root,
                                               std::string_view snapshot_id);
std::string BuildBatchOpLogSnapshotSegmentsKey(const std::string& snapshot_root,
                                               std::string_view snapshot_id);
std::string BuildBatchOpLogSnapshotObjectChunkKey(
    const std::string& snapshot_root, std::string_view snapshot_id,
    uint64_t chunk_index);
std::string BuildBatchOpLogSnapshotWeightMetadataKey(
    const std::string& snapshot_root, std::string_view snapshot_id);
std::string BuildBatchOpLogSnapshotVSegmentPartitionsKey(
    const std::string& snapshot_root, std::string_view snapshot_id);

std::string BuildBatchOpLogSnapshotObjectStorageKey(
    const std::string& snapshot_root, std::string_view snapshot_id);

}  // namespace mooncake::ha
