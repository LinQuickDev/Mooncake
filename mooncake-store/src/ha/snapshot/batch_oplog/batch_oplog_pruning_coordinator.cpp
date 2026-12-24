#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"

#include <algorithm>
#include <charconv>
#include <limits>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"

#include "ha_metric_manager.h"

namespace mooncake {
namespace {

bool InspectArtifact(SnapshotObjectStore& store, const std::string& key,
                     uint64_t size, uint32_t crc, bool require_checksum = false,
                     SnapshotObjectStore* retained = nullptr) {
    const auto inspection = store.InspectObject(key);
    if (size == 0 || !inspection || inspection->stored_size != size)
        return false;
    if (inspection->crc32c && *inspection->crc32c != crc) return false;
    // Local inspection reports only file size. A same-size corruption must
    // block floor advancement even when the separate GC sweep was skipped.
    if (!retained &&
        (inspection->crc32c || (!require_checksum && !store.LocalBasePath())))
        return true;
    std::vector<uint8_t> bytes;
    const auto verify = [&] {
        return bytes.size() == size &&
               Crc32cValue(bytes.data(), bytes.size()) == crc;
    };
    if (!store.DownloadBuffer(key, bytes) || !verify()) return false;
    if (!retained || retained == &store) return true;
    if (!retained->UploadBuffer(key, bytes)) return false;
    bytes.clear();
    return retained->DownloadBuffer(key, bytes) && verify();
}

bool ValidateSnapshot(SnapshotObjectStore& store, const std::string& root,
                      const std::string& pointer,
                      const ha::BatchOpLogSnapshotDescriptor& descriptor,
                      const std::function<bool()>& cancelled,
                      SnapshotObjectStore* retained = nullptr) {
    if (cancelled() ||
        descriptor.manifest_key != ha::BuildBatchOpLogSnapshotManifestKey(
                                       root, descriptor.snapshot_id))
        return false;
    std::string bytes;
    const auto descriptor_key =
        ha::BuildBatchOpLogSnapshotDescriptorKey(root, descriptor.snapshot_id);
    if (descriptor_key.empty() ||
        !store.DownloadString(descriptor_key, bytes) || bytes != pointer)
        return false;
    if (!store.DownloadString(descriptor.manifest_key, bytes) ||
        bytes.size() != descriptor.manifest_size ||
        Crc32cValue(bytes.data(), bytes.size()) != descriptor.manifest_crc32c)
        return false;
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(bytes);
    if (!manifest || manifest->schema_version != descriptor.schema_version ||
        manifest->snapshot_format != descriptor.snapshot_format ||
        manifest->snapshot_id != descriptor.snapshot_id ||
        manifest->last_included_batch_id != descriptor.last_included_batch_id ||
        manifest->last_included_seq != descriptor.last_included_seq ||
        manifest->producer_view_version != descriptor.producer_view_version ||
        manifest->segments.key != ha::BuildBatchOpLogSnapshotSegmentsKey(
                                      root, descriptor.snapshot_id) ||
        !InspectArtifact(store, manifest->segments.key,
                         manifest->segments.stored_size,
                         manifest->segments.crc32c, false, retained))
        return false;
    for (size_t i = 0; i < manifest->object_chunks.size(); ++i) {
        if (cancelled()) return false;
        const auto& chunk = manifest->object_chunks[i];
        if (chunk.chunk_index != i ||
            chunk.key != ha::BuildBatchOpLogSnapshotObjectChunkKey(
                             root, descriptor.snapshot_id, i) ||
            !InspectArtifact(store, chunk.key, chunk.stored_size, chunk.crc32c,
                             false, retained))
            return false;
    }
    if (manifest->object_storage) {
        const auto& objects = *manifest->object_storage;
        if (objects.key != ha::BuildBatchOpLogSnapshotObjectStorageKey(
                               root, descriptor.snapshot_id) ||
            !InspectArtifact(store, objects.key, objects.stored_size,
                             objects.crc32c, true, retained))
            return false;
    }
    if (manifest->weight_metadata) {
        const auto& weights = *manifest->weight_metadata;
        if (weights.key != ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                               root, descriptor.snapshot_id) ||
            !InspectArtifact(store, weights.key, weights.stored_size,
                             weights.crc32c, false, retained))
            return false;
    }
    if (manifest->vsegment_partitions) {
        const auto& vsegments = *manifest->vsegment_partitions;
        if (vsegments.key != ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                                 root, descriptor.snapshot_id) ||
            !InspectArtifact(store, vsegments.key, vsegments.stored_size,
                             vsegments.crc32c, false, retained))
            return false;
    }
    if (cancelled()) return false;
    if (!retained || retained == &store) return true;
    std::string read_back;
    return retained->UploadString(descriptor.manifest_key, bytes) &&
           retained->DownloadString(descriptor.manifest_key, read_back) &&
           read_back == bytes && !cancelled() &&
           retained->UploadString(descriptor_key, pointer) &&
           retained->DownloadString(descriptor_key, read_back) &&
           read_back == pointer;
}

}  // namespace

bool RetainBatchOpLogSnapshot(SnapshotObjectStore& source,
                              SnapshotObjectStore& local,
                              const std::string& root,
                              const std::string& pointer,
                              const std::function<bool()>& cancelled) {
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(pointer);
    return descriptor && ValidateSnapshot(source, root, pointer, *descriptor,
                                          cancelled, &local);
}

BatchOpLogPruningCoordinator::BatchOpLogPruningCoordinator(
    HaKvBackend& backend, SnapshotObjectStore& object_store,
    std::string cluster_id, std::string snapshot_root, std::string source_id)
    : backend_(backend),
      object_store_(object_store),
      cluster_id_(std::move(cluster_id)),
      snapshot_root_(std::move(snapshot_root)),
      source_id_(std::move(source_id)) {}

ErrorCode BatchOpLogPruningCoordinator::Run(
    const SnapshotMaintenanceLease& lease,
    const std::function<bool()>& cancelled, uint64_t max_floor,
    const std::vector<KvCompare>& fences, bool delete_batches,
    uint64_t max_batches_per_round) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Prune);
    const auto latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_, source_id_);
    const auto fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_, source_id_);
    const auto floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_, source_id_);
    const auto lock_key =
        ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_id_, source_id_);
    if (latest_key.empty() || snapshot_root_.empty() ||
        lease.lock_key() != lock_key || !backend_.SupportsTxn())
        return ErrorCode::INVALID_PARAMS;
    const auto stopped = [&] {
        return !lease.IsHeld() || (cancelled && cancelled());
    };
    if (stopped()) return ErrorCode::ETCD_TRANSACTION_FAIL;

    HAMetricManager::instance().update_snapshot_runtime(
        [](auto& metrics) { metrics.candidate_floor = 0; });
    std::string latest, fallback, old_floor;
    auto error = backend_.Get(latest_key, latest);
    if (error != ErrorCode::OK) return error;
    error = backend_.Get(fallback_key, fallback);
    // The first publication has no redundant recovery baseline yet.
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
        HAMetricManager::instance().record_snapshot_skip(
            HAMetricManager::SnapshotSkipReason::NoFallback);
        return metric_timer.Success(ErrorCode::OK);
    }
    if (error != ErrorCode::OK) return error;
    const auto latest_descriptor =
        ha::DecodeBatchOpLogSnapshotDescriptor(latest);
    const auto fallback_descriptor =
        ha::DecodeBatchOpLogSnapshotDescriptor(fallback);
    if (!latest_descriptor || !fallback_descriptor)
        return ErrorCode::INTERNAL_ERROR;
    uint64_t candidate =
        std::min(max_floor, fallback_descriptor->last_included_batch_id);
    if (candidate == 0 ||
        latest_descriptor->snapshot_id == fallback_descriptor->snapshot_id ||
        latest_descriptor->last_included_batch_id <=
            fallback_descriptor->last_included_batch_id) {
        HAMetricManager::instance().record_snapshot_skip(
            HAMetricManager::SnapshotSkipReason::InvalidPair);
        return metric_timer.Success(ErrorCode::OK);
    }

    HAMetricManager::instance().update_snapshot_runtime(
        [&](auto& metrics) { metrics.candidate_floor = candidate; });
    uint64_t floor = 0;
    error = backend_.Get(floor_key, old_floor);
    const bool floor_exists = error == ErrorCode::OK;
    if (!floor_exists && error != ErrorCode::ETCD_KEY_NOT_EXIST) return error;
    if (floor_exists) {
        const auto parsed = std::from_chars(
            old_floor.data(), old_floor.data() + old_floor.size(), floor);
        if (parsed.ec != std::errc() ||
            parsed.ptr != old_floor.data() + old_floor.size())
            return ErrorCode::INTERNAL_ERROR;
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, floor);
        });
        if (candidate < floor) {
            HAMetricManager::instance().record_snapshot_skip(
                HAMetricManager::SnapshotSkipReason::FloorAhead);
            return metric_timer.Success(ErrorCode::OK);
        }
    }

    if (max_batches_per_round == 0) return metric_timer.Success(ErrorCode::OK);
    const uint64_t round_ceiling =
        floor > std::numeric_limits<uint64_t>::max() - max_batches_per_round
            ? std::numeric_limits<uint64_t>::max()
            : floor + max_batches_per_round;
    candidate = std::min(candidate, round_ceiling);
    // A committed floor does not prove that the subsequent range delete
    // succeeded. Revalidate the snapshots and fences before retrying it.
    if (floor_exists && candidate == floor && !delete_batches) {
        return metric_timer.Success(ErrorCode::OK);
    }

    if (!ValidateSnapshot(object_store_, snapshot_root_, latest,
                          *latest_descriptor, stopped) ||
        !ValidateSnapshot(object_store_, snapshot_root_, fallback,
                          *fallback_descriptor, stopped))
        return ErrorCode::INTERNAL_ERROR;
    if (stopped()) return ErrorCode::ETCD_TRANSACTION_FAIL;

    KvTxn txn;
    txn.compares = {{.key = lock_key,
                     .kind = KvCompareKind::kValueEquals,
                     .expected_value = lease.owner_token()},
                    {.key = lock_key,
                     .kind = KvCompareKind::kCreateRevisionEquals,
                     .expected_value = "",
                     .expected_revision = lease.lock_create_revision()},
                    {.key = latest_key,
                     .kind = KvCompareKind::kValueEquals,
                     .expected_value = latest},
                    {.key = fallback_key,
                     .kind = KvCompareKind::kValueEquals,
                     .expected_value = fallback},
                    {.key = floor_key,
                     .kind = floor_exists ? KvCompareKind::kValueEquals
                                          : KvCompareKind::kKeyNotExists,
                     .expected_value = old_floor}};
    txn.compares.insert(txn.compares.end(), fences.begin(), fences.end());
    txn.puts.push_back({.key = floor_key, .value = std::to_string(candidate)});
    error = backend_.Txn(txn);
    if (error != ErrorCode::OK) return error;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.compaction_floor =
            std::max(metrics.compaction_floor, candidate);
        metrics.floor_advances_total += candidate > floor;
    });
    // Even if the lease is lost now, this range has already been advertised to
    // readers. A crash or failed delete leaves the floor in place; a later
    // successful publication can safely repeat this bounded deletion.
    if (!delete_batches || stopped())
        return metric_timer.Success(ErrorCode::OK);
    const auto delete_error =
        OpLogBatchStorage(cluster_id_, backend_, source_id_)
            .DeleteBatchesThrough(candidate);
    metric_timer.error = static_cast<int64_t>(delete_error);
    return delete_error;
}

}  // namespace mooncake
