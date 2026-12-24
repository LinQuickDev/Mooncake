#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"

#include <algorithm>
#include <charconv>
#include <system_error>
#include <unordered_set>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/snapshot_file_lock.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"

#include "ha_metric_manager.h"

namespace mooncake {
namespace {

bool VerifyObject(SnapshotObjectStore& store, const std::string& key,
                  uint64_t size, uint32_t crc) {
    auto inspection = store.InspectObject(key);
    if (!inspection || inspection->stored_size != size) return false;
    if (inspection->crc32c) return *inspection->crc32c == crc;
    std::vector<uint8_t> bytes;
    return store.DownloadBuffer(key, bytes) && bytes.size() == size &&
           Crc32cValue(bytes.data(), bytes.size()) == crc;
}

// Shared integrity verification for a published pointer: manifest key/size/CRC,
// manifest identity/schema, segments and every object/weight/storage/vsegment
// section key, size and CRC. Adds the verified artifact prefix to
// protected_prefixes on success only.
bool VerifyProtectedSnapshot(
    SnapshotObjectStore& store, const std::string& root,
    std::string_view pointer_json, std::string* snapshot_id,
    std::unordered_set<std::string>& protected_prefixes) {
    auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(pointer_json);
    if (!descriptor) return false;
    const std::string prefix = ha::BuildBatchOpLogSnapshotArtifactPrefix(
        root, descriptor->snapshot_id);
    if (prefix.empty() ||
        descriptor->manifest_key != ha::BuildBatchOpLogSnapshotManifestKey(
                                        root, descriptor->snapshot_id))
        return false;

    std::string manifest_json;
    if (!store.DownloadString(descriptor->manifest_key, manifest_json) ||
        manifest_json.size() != descriptor->manifest_size ||
        Crc32cValue(manifest_json.data(), manifest_json.size()) !=
            descriptor->manifest_crc32c)
        return false;
    auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    if (!manifest || manifest->schema_version != descriptor->schema_version ||
        manifest->snapshot_format != descriptor->snapshot_format ||
        manifest->snapshot_id != descriptor->snapshot_id ||
        manifest->segments.stored_size == 0 ||
        manifest->segments.key != ha::BuildBatchOpLogSnapshotSegmentsKey(
                                      root, descriptor->snapshot_id) ||
        !VerifyObject(store, manifest->segments.key,
                      manifest->segments.stored_size,
                      manifest->segments.crc32c))
        return false;
    for (size_t i = 0; i < manifest->object_chunks.size(); ++i) {
        const auto& chunk = manifest->object_chunks[i];
        if (chunk.chunk_index != i || chunk.stored_size == 0 ||
            chunk.key != ha::BuildBatchOpLogSnapshotObjectChunkKey(
                             root, descriptor->snapshot_id, i) ||
            !VerifyObject(store, chunk.key, chunk.stored_size, chunk.crc32c))
            return false;
    }
    if (manifest->object_storage) {
        const auto& objects = *manifest->object_storage;
        if (objects.key != ha::BuildBatchOpLogSnapshotObjectStorageKey(
                               root, descriptor->snapshot_id) ||
            !VerifyObject(store, objects.key, objects.stored_size,
                          objects.crc32c))
            return false;
    }
    if (manifest->weight_metadata) {
        const auto& weights = *manifest->weight_metadata;
        if (weights.key != ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                               root, descriptor->snapshot_id) ||
            !VerifyObject(store, weights.key, weights.stored_size,
                          weights.crc32c))
            return false;
    }
    if (manifest->vsegment_partitions) {
        const auto& vsegments = *manifest->vsegment_partitions;
        if (vsegments.key != ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                                 root, descriptor->snapshot_id) ||
            !VerifyObject(store, vsegments.key, vsegments.stored_size,
                          vsegments.crc32c))
            return false;
    }
    protected_prefixes.insert(prefix);
    if (snapshot_id != nullptr) {
        *snapshot_id = descriptor->snapshot_id;
    }
    return true;
}

}  // namespace

BatchOpLogSnapshotGc::BatchOpLogSnapshotGc(HaKvBackend& backend,
                                           SnapshotObjectStore& store,
                                           std::string cluster_id,
                                           std::string snapshot_root,
                                           std::string source_id)
    : backend_(backend),
      store_(store),
      cluster_(std::move(cluster_id)),
      root_(std::move(snapshot_root)),
      source_id_(std::move(source_id)) {}

ErrorCode BatchOpLogSnapshotGc::Run(
    const SnapshotMaintenanceLease& lease, std::string_view published,
    const std::optional<std::string>& expected_fallback) {
    return Run(lease, published, expected_fallback, {});
}

ErrorCode BatchOpLogSnapshotGc::Run(
    const SnapshotMaintenanceLease& lease, std::string_view published,
    const std::optional<std::string>& expected_fallback,
    const std::function<bool()>& cancelled) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Gc);
    if (!lease.IsHeld() || (cancelled && cancelled()))
        return ErrorCode::ETCD_TRANSACTION_FAIL;

    std::unordered_set<std::string> protected_prefixes;
    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_, source_id_);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_, source_id_);

    // Phase 1: validate pointer state and every referenced artifact.
    for (const auto& key : {latest_key, fallback_key}) {
        std::string pointer;
        const ErrorCode error = backend_.Get(key, pointer);
        const bool latest = key == latest_key;
        if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
            if (latest || expected_fallback.has_value())
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            continue;
        }
        if (error != ErrorCode::OK) return error;
        if ((latest && pointer != published) ||
            (!latest &&
             (!expected_fallback.has_value() || pointer != *expected_fallback)))
            return ErrorCode::ETCD_TRANSACTION_FAIL;

        if (!VerifyProtectedSnapshot(store_, root_, pointer, nullptr,
                                     protected_prefixes))
            return ErrorCode::INTERNAL_ERROR;
    }

    // Phase 2: derive candidate attempt prefixes from the batch-oplog root.
    if (!lease.IsHeld() || (cancelled && cancelled()))
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    const std::string namespace_prefix = root_ + "/batch-oplog/";
    std::vector<std::string> objects;
    if (!store_.ListObjectsWithPrefix(namespace_prefix, objects))
        return ErrorCode::INTERNAL_ERROR;
    std::unordered_set<std::string> candidates;
    for (const auto& object : objects) {
        if (!object.starts_with(namespace_prefix)) continue;
        const size_t end = object.find('/', namespace_prefix.size());
        if (end != std::string::npos)
            candidates.insert(object.substr(0, end + 1));
    }

    uint64_t orphan_prefixes = 0;
    for (const auto& prefix : candidates)
        orphan_prefixes += !protected_prefixes.contains(prefix);
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.gc_orphan_prefixes = orphan_prefixes;
        metrics.gc_deleted_prefixes = 0;
    });
    // Phase 3: fence every destructive operation.
    for (const auto& prefix : candidates) {
        if (protected_prefixes.contains(prefix)) continue;
        if (!lease.IsHeld() || (cancelled && cancelled()))
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        if (!store_.DeleteObjectsWithPrefix(prefix))
            return ErrorCode::INTERNAL_ERROR;
        HAMetricManager::instance().update_snapshot_runtime(
            [](auto& metrics) { ++metrics.gc_deleted_prefixes; });
    }
    return metric_timer.Success(ErrorCode::OK);
}

ErrorCode BatchOpLogSnapshotGc::RunPerStream(
    const SnapshotMaintenanceLease& lease,
    const PerStreamSnapshotGcOptions& options, size_t& deleted_count,
    const std::function<bool()>& cancelled) {
    deleted_count = 0;
    const std::string maintenance_key =
        ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_, source_id_);
    const std::string expected_root =
        ha::BuildBatchOpLogSnapshotRoot(cluster_, source_id_);
    const std::string global_root = ha::BuildBatchOpLogSnapshotRoot(cluster_);

    // Strict stream/root/lease scope checks: never accept global root or a
    // lease minted for another stream's maintenance key.
    if (source_id_.empty() || expected_root.empty() || root_ != expected_root ||
        root_ == global_root || options.max_prefixes_per_round == 0 ||
        !options.version_guard || maintenance_key.empty() ||
        lease.lock_key() != maintenance_key) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto cancelled_now = [&] { return cancelled && cancelled(); };
    if (!lease.IsHeld() || cancelled_now()) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }

    // Cross-process stream flock on local disk only. Non-local stores (or
    // stores without a local base path) are forbidden from per-stream GC.
    const std::string lock_path = BuildLocalStreamLockPath(store_, root_);
    if (lock_path.empty()) {
        return ErrorCode::NOT_SUPPORTED;
    }
    SnapshotFlockGuard excl_flock;
    const auto flock_res =
        SnapshotFlockGuard::TryAcquireExclusive(lock_path, excl_flock);
    if (flock_res == SnapshotFlockGuard::ExclusiveResult::kBusy) {
        // Active cross-process shared reader or another exclusive holder:
        // skip safely without blocking and without deleting anything.
        return ErrorCode::OK;
    }
    if (flock_res != SnapshotFlockGuard::ExclusiveResult::kAcquired ||
        !excl_flock.holds_lock()) {
        // Lock open/lock syscall failed: never delete without lock protection.
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }

    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_, source_id_);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_, source_id_);

    // Phase 1: BOTH latest and fallback must exist and read cleanly.
    std::string latest_pointer, fallback_pointer;
    ErrorCode err = backend_.Get(latest_key, latest_pointer);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) return ErrorCode::OK;
    if (err != ErrorCode::OK) return err;
    err = backend_.Get(fallback_key, fallback_pointer);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) return ErrorCode::OK;
    if (err != ErrorCode::OK) return err;

    std::unordered_set<std::string> protected_prefixes;
    std::string latest_snapshot_id, fallback_snapshot_id;
    if (!VerifyProtectedSnapshot(store_, root_, latest_pointer,
                                 &latest_snapshot_id, protected_prefixes) ||
        !VerifyProtectedSnapshot(store_, root_, fallback_pointer,
                                 &fallback_snapshot_id, protected_prefixes)) {
        return ErrorCode::INTERNAL_ERROR;
    }
    // Two DISTINCT published generations are required.
    if (latest_snapshot_id == fallback_snapshot_id) {
        return ErrorCode::OK;
    }

    // Pin maintenance/lease value observed at start so pointer or lease
    // changes mid-round stop reclamation immediately.
    std::string maintenance_value;
    err = backend_.Get(maintenance_key, maintenance_value);
    if (err != ErrorCode::OK) return err;
    if (maintenance_value != lease.owner_token() || !lease.IsHeld()) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }

    // Phase 2: list candidates under <stream_root>/batch-oplog/ and keep only
    // canonical snapshot directories (<root>/batch-oplog/<batch>-<lease>/).
    if (!lease.IsHeld() || cancelled_now()) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    const std::string namespace_prefix = root_ + "/batch-oplog/";
    if (!namespace_prefix.starts_with(root_ + "/") ||
        namespace_prefix.starts_with(global_root + "/batch-oplog/")) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::vector<std::string> objects;
    if (!store_.ListObjectsWithPrefix(namespace_prefix, objects)) {
        return ErrorCode::INTERNAL_ERROR;
    }

    struct Candidate {
        std::string prefix;
        std::string snapshot_id;
        uint64_t batch_id{0};
    };
    std::vector<Candidate> candidates;
    std::unordered_set<std::string> seen;
    for (const auto& object : objects) {
        if (!object.starts_with(namespace_prefix)) continue;
        const size_t end = object.find('/', namespace_prefix.size());
        if (end == std::string::npos) continue;
        const std::string prefix = object.substr(0, end + 1);
        if (protected_prefixes.contains(prefix) || seen.contains(prefix)) {
            continue;
        }
        const std::string candidate_id = prefix.substr(
            namespace_prefix.size(), end - namespace_prefix.size());
        // Exact round-trip also rejects non <batch>-<lease> directory names.
        if (candidate_id.empty() || ha::BuildBatchOpLogSnapshotArtifactPrefix(
                                        root_, candidate_id) != prefix) {
            continue;
        }
        const size_t dash = candidate_id.rfind('-');
        if (dash != std::string::npos &&
            candidate_id.substr(dash + 1) == lease.owner_token()) {
            // Never touch anything minted by the current lease token (in-flight
            // or just-produced versions of this lease).
            continue;
        }
        uint64_t batch_id = 0;
        const auto parsed = std::from_chars(
            candidate_id.data(), candidate_id.data() + dash, batch_id);
        if (parsed.ec != std::errc() ||
            parsed.ptr != candidate_id.data() + dash) {
            continue;
        }
        seen.insert(prefix);
        candidates.push_back({.prefix = prefix,
                              .snapshot_id = candidate_id,
                              .batch_id = batch_id});
    }
    std::sort(candidates.begin(), candidates.end(),
              [](const Candidate& a, const Candidate& b) {
                  if (a.batch_id != b.batch_id) return a.batch_id < b.batch_id;
                  return a.prefix < b.prefix;
              });

    // Phase 3: bounded per-prefix deletion with non-blocking exclusive pin.
    for (const auto& candidate : candidates) {
        if (deleted_count >= options.max_prefixes_per_round) break;
        if (!lease.IsHeld() || cancelled_now()) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }

        auto exclusive =
            options.version_guard->TryAcquireExclusive(candidate.snapshot_id);
        if (!exclusive) {
            // An active restore reader or reservation holds this version:
            // skip without waiting; do not consume deletion budget.
            continue;
        }

        // Re-validate fences and pointer bytes inside the exclusive lock so no
        // concurrent pointer rotation or lease loss can race this delete.
        if (!lease.IsHeld()) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        std::string cur_maintenance, cur_latest, cur_fallback;
        if (backend_.Get(maintenance_key, cur_maintenance) != ErrorCode::OK ||
            cur_maintenance != maintenance_value ||
            backend_.Get(latest_key, cur_latest) != ErrorCode::OK ||
            cur_latest != latest_pointer ||
            backend_.Get(fallback_key, cur_fallback) != ErrorCode::OK ||
            cur_fallback != fallback_pointer) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }

        if (!store_.DeleteObjectsWithPrefix(candidate.prefix)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        ++deleted_count;
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
