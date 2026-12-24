#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/snapshot_file_lock.h"
#include "ha/snapshot/object/snapshot_object_store.h"

#include "ha_metric_manager.h"
#include "vsegment/vsegment_ha.h"

namespace mooncake {
namespace {

enum class AttemptDisposition { kSuccess, kInvalid, kInfrastructure };

struct AttemptResult {
    AttemptDisposition disposition{AttemptDisposition::kInvalid};
    ErrorCode error{ErrorCode::DESERIALIZE_FAIL};
    BatchOpLogSnapshotRestoreResult value;
};

AttemptResult Invalid(ErrorCode error = ErrorCode::DESERIALIZE_FAIL) {
    return {AttemptDisposition::kInvalid, error, {}};
}

AttemptResult Infrastructure(
    ErrorCode error = ErrorCode::ETCD_OPERATION_ERROR) {
    return {AttemptDisposition::kInfrastructure, error, {}};
}

bool IsRetryableBackendError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED;
}

bool SameIdentity(const ha::BatchOpLogSnapshotDescriptor& descriptor,
                  const ha::BatchOpLogSnapshotManifest& manifest) {
    return descriptor.schema_version == manifest.schema_version &&
           descriptor.snapshot_format == manifest.snapshot_format &&
           descriptor.snapshot_id == manifest.snapshot_id &&
           descriptor.last_included_seq == manifest.last_included_seq &&
           descriptor.last_included_batch_id ==
               manifest.last_included_batch_id &&
           descriptor.producer_view_version == manifest.producer_view_version;
}

AttemptResult ReadVerifiedObject(SnapshotObjectStore& object_store,
                                 const std::string& key, uint64_t expected_size,
                                 uint32_t expected_crc,
                                 std::vector<uint8_t>& bytes) {
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return object_store.IsNotFoundError(inspection.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (inspection->stored_size != expected_size || expected_size == 0) {
        return Invalid();
    }
    if (inspection->crc32c && *inspection->crc32c != expected_crc) {
        return Invalid();
    }

    auto download = object_store.DownloadBuffer(key, bytes);
    if (!download) {
        return object_store.IsNotFoundError(download.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (bytes.size() != expected_size ||
        Crc32cValue(bytes.data(), bytes.size()) != expected_crc) {
        return Invalid();
    }
    return {AttemptDisposition::kSuccess, ErrorCode::OK, {}};
}

AttemptResult ReadDescriptorObject(SnapshotObjectStore& object_store,
                                   const std::string& key,
                                   std::string_view pointer_bytes) {
    std::vector<uint8_t> bytes;
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return object_store.IsNotFoundError(inspection.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (inspection->stored_size != pointer_bytes.size()) {
        return Invalid();
    }
    auto download = object_store.DownloadBuffer(key, bytes);
    if (!download) {
        return object_store.IsNotFoundError(download.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (bytes.size() != pointer_bytes.size() ||
        !std::equal(bytes.begin(), bytes.end(), pointer_bytes.begin(),
                    pointer_bytes.end())) {
        return Invalid();
    }
    return {AttemptDisposition::kSuccess, ErrorCode::OK, {}};
}

bool ValidateSegments(const std::vector<StandbySegmentInfo>& segments) {
    std::unordered_set<std::string> endpoints;
    for (const auto& segment : segments) {
        if (segment.transport_endpoint.empty() ||
            !endpoints.insert(segment.transport_endpoint).second) {
            return false;
        }
    }
    return true;
}

using VSegmentStates =
    std::unordered_map<std::string, vsegment::PartitionVSegmentSnapshot>;

// Applies VSEGMENT oplog records to `states` while a restore replays the
// suffix. The handler is removed on scope exit: a caller-supplied applier
// outlives this function's local state.
class ScopedVSegmentReplay {
   public:
    ScopedVSegmentReplay(OpLogApplier& applier, VSegmentStates& states)
        : applier_(applier) {
        applier_.SetVSegmentStateHandler([&states](const OpLogEntry& entry) {
            std::string detail;
            const ErrorCode error =
                vsegment::ApplyVSegmentStateEntry(entry, states, &detail);
            if (error != ErrorCode::OK) {
                LOG(ERROR) << "Snapshot restore rejected vsegment record seq="
                           << entry.sequence_id << ": " << detail;
            }
            return error == ErrorCode::OK;
        });
    }
    ~ScopedVSegmentReplay() { applier_.SetVSegmentStateHandler({}); }
    ScopedVSegmentReplay(const ScopedVSegmentReplay&) = delete;
    ScopedVSegmentReplay& operator=(const ScopedVSegmentReplay&) = delete;

   private:
    OpLogApplier& applier_;
};

// Deterministic (partition-id ordered) export.
std::vector<vsegment::PartitionVSegmentSnapshot> ExportVSegmentStates(
    VSegmentStates& states) {
    std::map<std::string, vsegment::PartitionVSegmentSnapshot> ordered;
    for (auto& [id, state] : states) ordered.emplace(id, std::move(state));
    std::vector<vsegment::PartitionVSegmentSnapshot> out;
    out.reserve(ordered.size());
    for (auto& [_, state] : ordered) out.push_back(std::move(state));
    return out;
}

void CopyRegistry(const StandbySegmentRegistry& source,
                  StandbySegmentRegistry& destination) {
    destination.Clear();
    for (const auto& segment : source.GetAllSegments()) {
        destination.OnSegmentMount(segment);
    }
}

AttemptResult ReplaySuffix(const std::string& cluster_id, HaKvBackend& backend,
                           OpLogApplier& applier, const DurablePrefix* baseline,
                           const std::function<bool()>& cancelled,
                           const std::string& source_id,
                           const BatchOpLogSnapshotRestoreHooks& hooks,
                           const std::string& progress_key,
                           uint64_t progress_base,
                           const DurablePrefix* target) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Replay);
    OpLogBatchStandbyReader reader(cluster_id, backend, applier, source_id);
    const DurablePrefix start =
        baseline == nullptr ? DurablePrefix{} : *baseline;
    if (reader.SetBaselineCursor(start) != ErrorCode::OK) {
        return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    }

    HAMetricManager::instance().update_snapshot_runtime(
        [](auto& metrics) { metrics.suffix_batches = 0; });
    std::chrono::milliseconds retry_backoff{50};
    uint64_t applied_batch_id = start.batch_id;
    uint64_t suffix_entries = 0;
    for (;;) {
        if (cancelled && cancelled()) {
            return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        size_t max_batches = 1024;
        if (target != nullptr) {
            // Fixed-target mode: baseline at/past target never underflows and
            // never issues PollOnce(0); exact (batch_id, last_seq) verified.
            if (applied_batch_id >= target->batch_id) {
                const uint64_t applied_seq =
                    applier.GetExpectedSequenceId() > 0
                        ? applier.GetExpectedSequenceId() - 1
                        : 0;
                if (applied_batch_id == target->batch_id &&
                    applied_seq == target->last_seq) {
                    metric_timer.error = 0;
                    return {AttemptDisposition::kSuccess,
                            ErrorCode::OK,
                            {.last_included_seq = target->last_seq,
                             .last_included_batch_id = target->batch_id}};
                }
                return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
            }
            const uint64_t remaining = target->batch_id - applied_batch_id;
            max_batches = remaining < 1024 ? static_cast<size_t>(remaining)
                                           : static_cast<size_t>(1024);
        }
        auto poll = reader.PollOnce(max_batches);
        // Count batches applied even on polls that end with an error: reader
        // can apply leading batches of a page before a later batch fails.
        applied_batch_id += poll.applied_batches;
        suffix_entries += poll.applied_entries;
        if (hooks.on_progress && poll.applied_entries > 0) {
            hooks.on_progress(progress_key, progress_base + suffix_entries);
        }
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.suffix_batches += poll.applied_batches;
            if (poll.durable_prefix_present)
                metrics.durable_batch = std::max(metrics.durable_batch,
                                                 poll.durable_prefix.batch_id);
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, poll.compaction_floor);
        });
        if (poll.error != ErrorCode::OK) {
            // Opt-in only: retry transient poll errors in place so the reader
            // resumes from its current applied cursor instead of discarding
            // snapshot/suffix progress. cancelled() bounds no-progress time.
            if (hooks.on_progress && IsRetryableBackendError(poll.error)) {
                if (hooks.retry_sleep) {
                    hooks.retry_sleep(retry_backoff);
                } else {
                    std::this_thread::sleep_for(retry_backoff);
                }
                retry_backoff =
                    std::min(retry_backoff * 2, std::chrono::milliseconds(500));
                continue;
            }
            return IsRetryableBackendError(poll.error)
                       ? Infrastructure(poll.error)
                       : Invalid(poll.error);
        }
        if (!poll.durable_prefix_present) {
            // A missing prefix cannot prove complete history, even for an
            // empty cluster.
            return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        }
        if (target == nullptr) {
            const uint64_t applied = applier.GetExpectedSequenceId() - 1;
            if (applied == poll.durable_prefix.last_seq) {
                metric_timer.error = 0;
                return {
                    AttemptDisposition::kSuccess,
                    ErrorCode::OK,
                    {.last_included_seq = poll.durable_prefix.last_seq,
                     .last_included_batch_id = poll.durable_prefix.batch_id}};
            }
        }
        if (poll.applied_entries == 0) {
            if (target != nullptr && applied_batch_id >= target->batch_id) {
                continue;
            }
            return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        }
        retry_backoff = std::chrono::milliseconds(50);
    }
}

AttemptResult RestorePointer(
    const std::string& cluster_id, HaKvBackend& backend,
    SnapshotObjectStore& object_store, const std::string& snapshot_root,
    std::string_view pointer_bytes, StandbyMetadataStore& metadata,
    StandbySegmentRegistry& registry, OpLogApplier* supplied_applier,
    const std::function<bool()>& cancelled, const std::string& source_id,
    const BatchOpLogSnapshotRestoreHooks& hooks,
    const DurablePrefix* target_durable_prefix) {
    if (cancelled && cancelled()) return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
    auto decoded_descriptor =
        ha::DecodeBatchOpLogSnapshotDescriptor(pointer_bytes);
    if (!decoded_descriptor) {
        return Invalid();
    }
    const auto& descriptor = *decoded_descriptor;
    const std::string expected_manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(snapshot_root,
                                               descriptor.snapshot_id);
    if (descriptor.manifest_key != expected_manifest_key) {
        return Invalid();
    }
    const std::string descriptor_key = ha::BuildBatchOpLogSnapshotDescriptorKey(
        snapshot_root, descriptor.snapshot_id);
    if (descriptor_key.empty()) {
        return Invalid();
    }

    auto read_descriptor =
        ReadDescriptorObject(object_store, descriptor_key, pointer_bytes);
    if (read_descriptor.disposition != AttemptDisposition::kSuccess) {
        return read_descriptor;
    }

    std::vector<uint8_t> manifest_bytes;
    auto read_manifest = ReadVerifiedObject(
        object_store, descriptor.manifest_key, descriptor.manifest_size,
        descriptor.manifest_crc32c, manifest_bytes);
    if (read_manifest.disposition != AttemptDisposition::kSuccess) {
        return read_manifest;
    }
    auto decoded_manifest = ha::DecodeBatchOpLogSnapshotManifest(
        std::string_view(reinterpret_cast<const char*>(manifest_bytes.data()),
                         manifest_bytes.size()));
    std::vector<uint8_t>().swap(manifest_bytes);
    if (!decoded_manifest || !SameIdentity(descriptor, *decoded_manifest)) {
        return Invalid();
    }
    const auto& manifest = *decoded_manifest;
    const std::string expected_segments_key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(snapshot_root,
                                               descriptor.snapshot_id);
    if (descriptor.manifest_key != expected_manifest_key ||
        manifest.segments.key != expected_segments_key) {
        return Invalid();
    }

    std::vector<uint8_t> segments_bytes;
    auto read_segments = ReadVerifiedObject(
        object_store, manifest.segments.key, manifest.segments.stored_size,
        manifest.segments.crc32c, segments_bytes);
    if (read_segments.disposition != AttemptDisposition::kSuccess) {
        return read_segments;
    }
    auto decoded_segments = DecodeBatchOpLogSnapshotSegments(segments_bytes);
    std::vector<uint8_t>().swap(segments_bytes);
    if (!decoded_segments || !ValidateSegments(*decoded_segments)) {
        return Invalid();
    }

    if (manifest.object_storage) {
        const auto& objects = *manifest.object_storage;
        if (objects.key != ha::BuildBatchOpLogSnapshotObjectStorageKey(
                               snapshot_root, descriptor.snapshot_id))
            return Invalid();
        std::vector<uint8_t> bytes;
        auto read =
            ReadVerifiedObject(object_store, objects.key, objects.stored_size,
                               objects.crc32c, bytes);
        if (read.disposition != AttemptDisposition::kSuccess) return read;
        ObjectReplicaSnapshot restored;
        if (struct_pack::deserialize_to(restored, bytes) !=
                struct_pack::errc::ok ||
            !metadata.RestoreObjectReplicas(restored))
            return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    if (manifest.weight_metadata) {
        const auto& weights = *manifest.weight_metadata;
        if (weights.key != ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                               snapshot_root, descriptor.snapshot_id)) {
            return Invalid();
        }
        std::vector<uint8_t> weight_bytes;
        auto read_weights =
            ReadVerifiedObject(object_store, weights.key, weights.stored_size,
                               weights.crc32c, weight_bytes);
        if (read_weights.disposition != AttemptDisposition::kSuccess) {
            return read_weights;
        }
        auto decoded_weights =
            DecodeBatchOpLogSnapshotWeightMetadata(weight_bytes);
        if (!decoded_weights ||
            !metadata.RestoreWeightMetadata(*decoded_weights)) {
            return Invalid(ErrorCode::DESERIALIZE_FAIL);
        }
    }

    VSegmentStates vsegment_states;
    if (manifest.vsegment_partitions) {
        const auto& section = *manifest.vsegment_partitions;
        if (section.key != ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                               snapshot_root, descriptor.snapshot_id)) {
            return Invalid();
        }
        std::vector<uint8_t> section_bytes;
        auto read_section =
            ReadVerifiedObject(object_store, section.key, section.stored_size,
                               section.crc32c, section_bytes);
        if (read_section.disposition != AttemptDisposition::kSuccess) {
            return read_section;
        }
        auto decoded_partitions =
            DecodeBatchOpLogSnapshotVSegmentPartitions(section_bytes);
        if (!decoded_partitions) {
            return Invalid(ErrorCode::DESERIALIZE_FAIL);
        }
        for (auto& partition : *decoded_partitions) {
            if (partition.partition_id.empty() ||
                !vsegment_states
                     .emplace(partition.partition_id, std::move(partition))
                     .second) {
                return Invalid(ErrorCode::DESERIALIZE_FAIL);
            }
        }
    }

    std::unique_ptr<OpLogApplier> owned_applier;
    OpLogApplier* applier = supplied_applier;
    if (applier == nullptr) {
        owned_applier = std::make_unique<OpLogApplier>(&metadata, cluster_id);
        applier = owned_applier.get();
    }
    applier->LoadSegmentRegistry(*decoded_segments);
    const DurablePrefix baseline{.batch_id = descriptor.last_included_batch_id,
                                 .last_seq = descriptor.last_included_seq};
    applier->Recover(baseline.last_seq);

    uint64_t entries_restored = 0;
    const std::string progress_key = "snap:" + descriptor.snapshot_id;
    for (size_t i = 0; i < manifest.object_chunks.size(); ++i) {
        if (cancelled && cancelled()) {
            return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        const auto& chunk = manifest.object_chunks[i];
        const std::string expected_key =
            ha::BuildBatchOpLogSnapshotObjectChunkKey(
                snapshot_root, descriptor.snapshot_id, i);
        if (chunk.chunk_index != i || chunk.key != expected_key) {
            return Invalid();
        }
        std::vector<uint8_t> chunk_bytes;
        auto read_chunk =
            ReadVerifiedObject(object_store, chunk.key, chunk.stored_size,
                               chunk.crc32c, chunk_bytes);
        if (read_chunk.disposition != AttemptDisposition::kSuccess) {
            return read_chunk;
        }
        auto decoded_chunk = DecodeBatchOpLogSnapshotObjectChunk(
            chunk_bytes, i, chunk.object_count);
        if (!decoded_chunk) {
            return Invalid();
        }
        for (const auto& entry : decoded_chunk->objects) {
            if (cancelled && cancelled()) {
                return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
            }
            if (entry.key.empty() || !TenantId(entry.tenant_id).IsValid()) {
                return Invalid();
            }
            std::unordered_set<ReplicaID> object_ids;
            for (const auto& replica : entry.metadata.replicas) {
                if (replica.id == 0 || !object_ids.insert(replica.id).second) {
                    return Invalid();
                }
            }
            if (!metadata.RestoreMetadata(entry.tenant_id, entry.key,
                                          entry.metadata)) {
                return Invalid();
            }
            ++entries_restored;
            if (hooks.on_progress && entries_restored % 1024 == 0) {
                hooks.on_progress(progress_key, entries_restored);
            }
        }
        if (hooks.on_progress) {
            hooks.on_progress(progress_key, entries_restored);
        }
    }

    AttemptResult suffix;
    {
        ScopedVSegmentReplay vsegment_replay(*applier, vsegment_states);
        suffix = ReplaySuffix(cluster_id, backend, *applier, &baseline,
                              cancelled, source_id, hooks, progress_key,
                              entries_restored, target_durable_prefix);
    }
    if (suffix.disposition != AttemptDisposition::kSuccess) {
        return suffix;
    }
    ReplicaID live_max_replica_id = 0;
    if (!metadata.ValidateReplicaIds(live_max_replica_id)) {
        return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    CopyRegistry(applier->GetSegmentRegistry(), registry);
    uint64_t chunk_bytes = 0;
    for (const auto& chunk : manifest.object_chunks)
        chunk_bytes += chunk.stored_size;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.chunk_count = manifest.object_chunks.size();
        metrics.chunk_bytes = chunk_bytes;
        metrics.snapshot_bytes =
            metrics.chunk_bytes + manifest.segments.stored_size +
            (manifest.weight_metadata ? manifest.weight_metadata->stored_size
                                      : 0) +
            (manifest.object_storage ? manifest.object_storage->stored_size
                                     : 0) +
            (manifest.vsegment_partitions
                 ? manifest.vsegment_partitions->stored_size
                 : 0) +
            descriptor.manifest_size + pointer_bytes.size();
    });
    return {AttemptDisposition::kSuccess,
            ErrorCode::OK,
            {.last_included_seq = descriptor.last_included_seq,
             .last_included_batch_id = descriptor.last_included_batch_id,
             .last_applied_seq = suffix.value.last_included_seq,
             .last_applied_batch_id = suffix.value.last_included_batch_id,
             .producer_view_version = descriptor.producer_view_version,
             .max_replica_id = live_max_replica_id,
             .vsegment_partitions = ExportVSegmentStates(vsegment_states),
             .from_snapshot = true}};
}

AttemptResult RestoreCompleteOpLog(
    const std::string& cluster_id, HaKvBackend& backend,
    StandbyMetadataStore& metadata, StandbySegmentRegistry& registry,
    OpLogApplier* supplied_applier, const std::function<bool()>& cancelled,
    const std::string& source_id, const BatchOpLogSnapshotRestoreHooks& hooks,
    const DurablePrefix* target_durable_prefix) {
    if (cancelled && cancelled()) return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
    std::unique_ptr<OpLogApplier> owned_applier;
    OpLogApplier* applier = supplied_applier;
    if (applier == nullptr) {
        owned_applier = std::make_unique<OpLogApplier>(&metadata, cluster_id);
        applier = owned_applier.get();
    }
    applier->Recover(0);
    applier->LoadSegmentRegistry({});
    OpLogBatchStorage storage(cluster_id, backend, source_id);
    DurablePrefix durable_prefix;
    const ErrorCode init_error = storage.InitDurablePrefix(durable_prefix);
    if (init_error != ErrorCode::OK) {
        return IsRetryableBackendError(init_error) ? Infrastructure(init_error)
                                                   : Invalid(init_error);
    }
    VSegmentStates vsegment_states;
    AttemptResult replay;
    {
        ScopedVSegmentReplay vsegment_replay(*applier, vsegment_states);
        replay =
            ReplaySuffix(cluster_id, backend, *applier, nullptr, cancelled,
                         source_id, hooks, "full", 0, target_durable_prefix);
    }
    if (replay.disposition != AttemptDisposition::kSuccess) {
        return replay;
    }
    replay.value.vsegment_partitions = ExportVSegmentStates(vsegment_states);
    ReplicaID max_replica_id = 0;
    if (!metadata.ValidateReplicaIds(max_replica_id)) {
        return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    CopyRegistry(applier->GetSegmentRegistry(), registry);
    replay.value.max_replica_id = max_replica_id;
    replay.value.last_applied_seq = replay.value.last_included_seq;
    replay.value.last_applied_batch_id = replay.value.last_included_batch_id;
    return replay;
}

}  // namespace

BatchOpLogSnapshotProvider::BatchOpLogSnapshotProvider(
    std::string cluster_id, HaKvBackend& backend,
    SnapshotObjectStore& object_store, std::string snapshot_root,
    std::string source_id, std::shared_ptr<SnapshotVersionGuard> version_guard,
    std::string lock_file_path)
    : cluster_id_(std::move(cluster_id)),
      backend_(backend),
      object_store_(object_store),
      snapshot_root_(std::move(snapshot_root)),
      source_id_(std::move(source_id)),
      version_guard_(std::move(version_guard)),
      lock_file_path_(std::move(lock_file_path)) {}

tl::expected<BatchOpLogSnapshotRestoreResult, ErrorCode>
BatchOpLogSnapshotProvider::RestoreBaseline(
    StandbyMetadataStore& metadata, StandbySegmentRegistry& registry,
    OpLogApplier* applier, uint64_t minimum_snapshot_batch,
    std::function<bool()> cancelled,
    const BatchOpLogSnapshotRestoreHooks& hooks,
    const DurablePrefix* target_durable_prefix) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Bootstrap);
    metadata.Clear();
    registry.Clear();
    if (!NormalizeAndValidateClusterId(cluster_id_) || cluster_id_.empty() ||
        snapshot_root_.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Stream-level shared flock spanning pointer fetch until snapshot restore
    // completes (separate fd per call, LOCK_SH blocking, never nested).
    SnapshotFlockGuard flock_guard;
    if (!lock_file_path_.empty()) {
        const ErrorCode lock_err =
            SnapshotFlockGuard::AcquireShared(lock_file_path_, flock_guard);
        if (lock_err != ErrorCode::OK) {
            return tl::make_unexpected(lock_err);
        }
    }
    OpLogBatchStorage storage(cluster_id_, backend_, source_id_);
    uint64_t floor = 0;
    const auto floor_error = storage.ReadCompactionFloor(floor);
    if (floor_error != ErrorCode::OK &&
        floor_error != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return tl::make_unexpected(floor_error);
    }
    if (floor_error == ErrorCode::OK) {
        minimum_snapshot_batch = std::max(minimum_snapshot_batch, floor);
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, floor);
        });
    }

    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_, source_id_);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_, source_id_);
    if (latest_key.empty() || fallback_key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (const std::string& pointer_key : {latest_key, fallback_key}) {
        if (cancelled && cancelled())
            return tl::make_unexpected(ErrorCode::ETCD_CTX_CANCELLED);
        std::string pointer_bytes;
        const ErrorCode pointer_error =
            backend_.Get(pointer_key, pointer_bytes);
        const bool latest = pointer_key == latest_key;
        if (pointer_error == ErrorCode::ETCD_KEY_NOT_EXIST) {
            HAMetricManager::instance().update_snapshot_runtime(
                [&](auto& metrics) {
                    (latest ? metrics.latest_created_at_ms
                            : metrics.fallback_created_at_ms) = std::nullopt;
                    (latest ? metrics.latest_batch : metrics.fallback_batch) =
                        0;
                });
            continue;
        }
        if (pointer_error != ErrorCode::OK) {
            return tl::make_unexpected(pointer_error);
        }

        auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(pointer_bytes);
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            (latest ? metrics.latest_created_at_ms
                    : metrics.fallback_created_at_ms) =
                descriptor ? std::optional<int64_t>(descriptor->created_at_ms)
                           : std::nullopt;
            (latest ? metrics.latest_batch : metrics.fallback_batch) =
                descriptor ? descriptor->last_included_batch_id : 0;
        });
        if (!descriptor ||
            descriptor->last_included_batch_id < minimum_snapshot_batch) {
            continue;
        }
        // Pin this snapshot version against in-process GC for the whole
        // artifact read + suffix replay attempt (RAII released on exit).
        std::optional<SnapshotVersionGuard::SharedPin> read_pin;
        if (version_guard_) {
            read_pin.emplace(
                version_guard_->AcquireShared(descriptor->snapshot_id));
        }
        auto attempt =
            RestorePointer(cluster_id_, backend_, object_store_, snapshot_root_,
                           pointer_bytes, metadata, registry, applier,
                           cancelled, source_id_, hooks, target_durable_prefix);
        if (attempt.disposition == AttemptDisposition::kSuccess) {
            return metric_timer.Success(attempt.value);
        }
        metadata.Clear();
        registry.Clear();
        if (applier != nullptr) {
            applier->Recover(0);
            applier->LoadSegmentRegistry({});
        }
        if (attempt.disposition == AttemptDisposition::kInfrastructure) {
            return tl::make_unexpected(attempt.error);
        }
        LOG(WARNING) << "Snapshot pointer rejected, will try next pointer or "
                        "full OpLog replay: source="
                     << source_id_ << ", pointer_key=" << pointer_key
                     << ", err=" << toString(attempt.error);
    }

    if (minimum_snapshot_batch != 0) {
        return tl::make_unexpected(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    }
    auto full_replay = RestoreCompleteOpLog(
        cluster_id_, backend_, metadata, registry, applier, cancelled,
        source_id_, hooks, target_durable_prefix);
    if (full_replay.disposition != AttemptDisposition::kSuccess) {
        metadata.Clear();
        registry.Clear();
        return tl::make_unexpected(full_replay.error);
    }
    return metric_timer.Success(full_replay.value);
}

}  // namespace mooncake
