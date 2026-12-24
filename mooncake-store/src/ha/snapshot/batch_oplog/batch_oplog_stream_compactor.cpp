#include "ha/snapshot/batch_oplog/batch_oplog_stream_compactor.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <exception>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/snapshot_file_lock.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha/standby_metadata_store.h"
#include "metadata_store.h"

namespace mooncake {
namespace {

int64_t CurrentTimeMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

ErrorCode ReadValidPublishedBatchId(HaKvBackend& backend,
                                    const std::string& key, uint64_t& batch_id,
                                    bool& valid) {
    batch_id = 0;
    valid = false;
    std::string value;
    const ErrorCode err = backend.Get(key, value);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return ErrorCode::OK;
    }
    if (err != ErrorCode::OK) {
        return err;
    }
    auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(value);
    if (descriptor) {
        valid = true;
        batch_id = descriptor->last_included_batch_id;
    }
    return ErrorCode::OK;
}

}  // namespace

BatchOpLogStreamCompactor::BatchOpLogStreamCompactor(
    HaKvBackend& backend, SnapshotObjectStore& object_store,
    std::string cluster_id, std::string source_id,
    uint64_t snapshot_interval_seconds, size_t chunk_object_count,
    LeaseFactory lease_factory,
    const BatchOpLogStreamCompactorGcOptions& gc_options,
    const BatchOpLogStreamCompactorResourceOptions& resource_options,
    const BatchOpLogStreamCompactorReplicationOptions& replication_options,
    const BatchOpLogStreamCompactorPruningOptions& pruning_options)
    : backend_(backend),
      object_store_(object_store),
      cluster_id_(std::move(cluster_id)),
      source_id_(std::move(source_id)),
      snapshot_root_(ha::BuildBatchOpLogSnapshotRoot(cluster_id_, source_id_)),
      snapshot_interval_seconds_(snapshot_interval_seconds),
      chunk_object_count_(chunk_object_count),
      lease_factory_(std::move(lease_factory)),
      gc_options_(gc_options),
      resource_options_(resource_options),
      replication_options_(replication_options),
      pruning_options_(pruning_options),
      replication_pending_(replication_options.required &&
                           pruning_options.enabled) {
    if (!gc_options_.version_guard) {
        gc_options_.version_guard = std::make_shared<SnapshotVersionGuard>();
    }
}

BatchOpLogStreamCompactor::~BatchOpLogStreamCompactor() { Stop(); }

void BatchOpLogStreamCompactor::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (worker_.joinable() || stop_requested_) {
        return;
    }
    worker_ = std::thread(&BatchOpLogStreamCompactor::SchedulerLoop, this);
}

void BatchOpLogStreamCompactor::Stop() {
    std::thread worker;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = true;
        worker = std::move(worker_);
    }
    cv_.notify_all();
    if (worker.joinable()) {
        worker.join();
    }
}

bool BatchOpLogStreamCompactor::IsRunning() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return worker_.joinable() && !stop_requested_;
}

bool BatchOpLogStreamCompactor::StopRequested() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stop_requested_;
}

void BatchOpLogStreamCompactor::WaitFor(std::chrono::milliseconds duration) {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait_for(lock, duration, [this] { return stop_requested_; });
}

ErrorCode BatchOpLogStreamCompactor::RunOnce() {
    if (StopRequested()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    std::string normalized_cluster = cluster_id_;
    if (source_id_.empty() || snapshot_root_.empty() ||
        chunk_object_count_ == 0 ||
        !NormalizeAndValidateClusterId(normalized_cluster) ||
        normalized_cluster.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }

    OpLogBatchStorage storage(cluster_id_, backend_, source_id_);
    DurablePrefix durable_prefix;
    ErrorCode err = storage.ReadDurablePrefix(durable_prefix);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return ErrorCode::OK;
    }
    if (err != ErrorCode::OK) {
        return err;
    }
    if (durable_prefix.batch_id == 0) {
        return ErrorCode::OK;
    }

    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_, source_id_);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_, source_id_);
    uint64_t latest_batch = 0;
    uint64_t fallback_batch = 0;
    bool latest_valid = false;
    bool fallback_valid = false;
    err = ReadValidPublishedBatchId(backend_, latest_key, latest_batch,
                                    latest_valid);
    if (err != ErrorCode::OK) {
        return err;
    }
    err = ReadValidPublishedBatchId(backend_, fallback_key, fallback_batch,
                                    fallback_valid);
    if (err != ErrorCode::OK) {
        return err;
    }
    const uint64_t max_published = std::max(
        latest_valid ? latest_batch : 0, fallback_valid ? fallback_batch : 0);
    if (durable_prefix.batch_id <= max_published && !replication_pending_ &&
        !pruning_options_.enabled) {
        return ErrorCode::OK;
    }

    auto lease = lease_factory_ ? lease_factory_()
                                : std::make_unique<SnapshotMaintenanceLease>(
                                      cluster_id_, source_id_);
    if (!lease) {
        return ErrorCode::OK;
    }
    const ErrorCode lease_err =
        lease->IsHeld() ? ErrorCode::OK : lease->Acquire();
    if (lease_err != ErrorCode::OK) {
        // A busy maintenance lease means another cycle/holder is active.
        return lease_err == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::OK
                                                             : lease_err;
    }

    // Re-check after fencing the stream's maintenance lease.
    err = storage.ReadDurablePrefix(durable_prefix);
    if (err != ErrorCode::OK) {
        return err;
    }
    err = ReadValidPublishedBatchId(backend_, latest_key, latest_batch,
                                    latest_valid);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (durable_prefix.batch_id == 0) return ErrorCode::OK;
    if (latest_valid && durable_prefix.batch_id <= latest_batch) {
        if (replication_pending_) {
            std::string latest_json;
            std::string fallback_json;
            err = backend_.Get(latest_key, latest_json);
            if (err != ErrorCode::OK) return err;
            err = backend_.Get(fallback_key, fallback_json);
            if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST) {
                return err;
            }
            const bool retained =
                replication_options_.retain &&
                replication_options_.retain(
                    lease->owner_token(), latest_json,
                    err == ErrorCode::OK ? fallback_json : "");
            if (!retained) return ErrorCode::OK;
            replication_pending_ = false;
        }
        if (pruning_options_.enabled) PrunePublishedSnapshots(*lease);
        return ErrorCode::OK;
    }
    // Fixed convergence target for this cycle: batches committed after this
    // durable prefix stay as suffix for the next snapshot.
    const DurablePrefix target_prefix = durable_prefix;

    bool published_new = false;
    const ErrorCode cycle_err = [&]() -> ErrorCode {
        // Temporary state lives only for this attempt and is released on exit.
        StandbyMetadataStore temp_metadata;
        StandbySegmentRegistry temp_registry;
        OpLogApplier applier(&temp_metadata, cluster_id_);
        const std::string lock_path =
            BuildLocalStreamLockPath(object_store_, snapshot_root_);
        BatchOpLogSnapshotProvider provider(
            cluster_id_, backend_, object_store_, snapshot_root_, source_id_,
            gc_options_.version_guard, lock_path);
        bool budget_exceeded = false;
        size_t estimated_memory_bytes = 0;
        const auto check_memory_budget = [&] {
            estimated_memory_bytes = temp_metadata.EstimateMemoryBytes();
            if (estimated_memory_bytes >
                resource_options_.max_temporary_memory_bytes) {
                budget_exceeded = true;
            }
            return !budget_exceeded;
        };
        const auto restore_started = std::chrono::steady_clock::now();
        uint64_t throttled_position = 0;
        BatchOpLogSnapshotRestoreHooks hooks;
        hooks.on_progress = [&](const std::string&, uint64_t position) {
            if (!check_memory_budget()) return;
            const uint64_t rate =
                resource_options_.max_restore_entries_per_second;
            if (rate == 0 || position <= throttled_position) return;
            throttled_position = position;
            const std::chrono::duration<double> expected =
                std::chrono::duration<double>(static_cast<double>(position) /
                                              static_cast<double>(rate));
            const auto actual =
                std::chrono::steady_clock::now() - restore_started;
            if (expected > actual) {
                WaitFor(std::chrono::duration_cast<std::chrono::milliseconds>(
                    expected - actual));
            }
        };
        hooks.retry_sleep = [this](std::chrono::milliseconds duration) {
            WaitFor(duration);
        };
        auto restored = provider.RestoreBaseline(
            temp_metadata, temp_registry, &applier, 0,
            [this, &budget_exceeded] {
                return StopRequested() || budget_exceeded;
            },
            hooks, &target_prefix);
        if (!restored) {
            if (budget_exceeded) {
                LOG(WARNING) << "Stream snapshot temporary memory budget "
                                "exceeded: source="
                             << source_id_
                             << ", estimated_bytes=" << estimated_memory_bytes
                             << ", budget_bytes="
                             << resource_options_.max_temporary_memory_bytes;
                return ErrorCode::BUFFER_OVERFLOW;
            }
            if (StopRequested()) {
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            return restored.error();
        }
        if (!check_memory_budget()) {
            LOG(WARNING)
                << "Stream snapshot temporary memory budget exceeded: source="
                << source_id_ << ", estimated_bytes=" << estimated_memory_bytes
                << ", budget_bytes="
                << resource_options_.max_temporary_memory_bytes;
            return ErrorCode::BUFFER_OVERFLOW;
        }

        const uint64_t snap_batch = restored->last_applied_batch_id;
        const uint64_t snap_seq = restored->last_applied_seq;
        if (snap_batch != target_prefix.batch_id ||
            snap_seq != target_prefix.last_seq) {
            LOG(WARNING)
                << "Stream snapshot cursor mismatch with target: source="
                << source_id_ << ", got (" << snap_batch << ", " << snap_seq
                << "), target (" << target_prefix.batch_id << ", "
                << target_prefix.last_seq << ")";
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
        if (latest_valid && snap_batch <= latest_batch) {
            return ErrorCode::OK;
        }

        ViewVersionId producer_view = restored->producer_view_version;
        ViewVersionId stored_view = 0;
        const ErrorCode view_err = storage.ReadProducerView(stored_view);
        if (view_err == ErrorCode::OK) {
            producer_view = stored_view;
        } else if (view_err != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return view_err;
        }

        if (lease->owner_token().empty()) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        const std::string snapshot_id =
            std::to_string(snap_batch) + "-" + lease->owner_token();
        const std::string artifact_prefix =
            ha::BuildBatchOpLogSnapshotArtifactPrefix(snapshot_root_,
                                                      snapshot_id);
        if (artifact_prefix.empty()) {
            return ErrorCode::INVALID_PARAMS;
        }

        BatchOpLogSnapshotMaterializedData data;
        data.last_included_seq = snap_seq;
        data.last_included_batch_id = snap_batch;
        data.producer_view_version = producer_view;
        data.segments = temp_registry.GetAllSegments();
        data.weight_metadata = temp_metadata.SnapshotWeightMetadata();
        data.object_storage = temp_metadata.SnapshotObjectReplicas();
        data.vsegment_partitions = std::move(restored->vsegment_partitions);

        auto cursor = temp_metadata.BeginSnapshotTraversal();
        BatchOpLogSnapshotWriter writer(object_store_);
        auto descriptor_json = writer.WriteMaterialized(
            data, snapshot_root_, snapshot_id, chunk_object_count_,
            CurrentTimeMs(),
            [&temp_metadata, &cursor](size_t count,
                                      std::vector<StandbyObjectEntry>& out) {
                return temp_metadata.CopyNextSnapshotChunk(count, cursor, out);
            },
            [&cursor] { return cursor.done(); },
            [this] { return StopRequested(); });
        if (!descriptor_json) {
            if (StopRequested()) {
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            LOG(WARNING) << "Stream snapshot write failed, source="
                         << source_id_ << ": " << descriptor_json.error();
            return ErrorCode::INTERNAL_ERROR;
        }

        if (StopRequested()) {
            auto cleanup =
                object_store_.DeleteObjectsWithPrefix(artifact_prefix);
            if (!cleanup) {
                LOG(WARNING) << "Failed to clean stopped stream snapshot "
                                "candidate: "
                             << cleanup.error();
            }
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }

        BatchOpLogSnapshotPublisher publisher(backend_, cluster_id_,
                                              source_id_);
        std::optional<std::string> expected_fallback;
        const auto publication = publisher.PublishWithResult(
            *lease, *descriptor_json, &expected_fallback);
        const auto publish_err = publication.ToLegacyError();
        if (publication.status == KvWriteStatus::kOutcomeUnknown) {
            LOG(WARNING)
                << "Stream snapshot publication outcome unknown; retaining "
                << snapshot_id;
            return publish_err;
        }
        if (publish_err != ErrorCode::OK) {
            auto cleanup =
                object_store_.DeleteObjectsWithPrefix(artifact_prefix);
            if (!cleanup) {
                LOG(WARNING) << "Failed to clean unpublished stream snapshot "
                                "candidate: "
                             << cleanup.error();
            }
            return publish_err;
        }
        if (replication_options_.required) {
            const bool retained = replication_options_.retain &&
                                  replication_options_.retain(
                                      lease->owner_token(), *descriptor_json,
                                      expected_fallback.value_or(""));
            if (!retained) {
                replication_pending_ = true;
                LOG(WARNING) << "Stream snapshot remote retention deferred: "
                                "source="
                             << source_id_ << ", snapshot_id=" << snapshot_id;
                return ErrorCode::OK;
            }
            replication_pending_ = false;
        }
        LOG(INFO) << "Published per-stream OpLog snapshot: cluster="
                  << cluster_id_ << ", source=" << source_id_
                  << ", snapshot_id=" << snapshot_id;
        published_new = true;
        return ErrorCode::OK;
    }();

    if (!published_new || cycle_err != ErrorCode::OK) {
        return cycle_err;
    }

    // Reclaim old per-stream snapshot objects after releasing temporary state
    // and while still holding the stream maintenance lease. Best-effort only:
    // a skipped or failed sweep never fails an already-published snapshot.
    // Explicit pruning must also bound the source's local snapshot history.
    if ((gc_options_.enabled ||
         (pruning_options_.enabled && object_store_.LocalBasePath())) &&
        !StopRequested()) {
        BatchOpLogSnapshotGc gc(backend_, object_store_, cluster_id_,
                                snapshot_root_, source_id_);
        PerStreamSnapshotGcOptions gc_opts;
        gc_opts.max_prefixes_per_round = gc_options_.max_prefixes_per_round;
        gc_opts.version_guard = gc_options_.version_guard;
        size_t deleted = 0;
        const ErrorCode gc_err = gc.RunPerStream(
            *lease, gc_opts, deleted, [this] { return StopRequested(); });
        if (gc_err != ErrorCode::OK) {
            LOG(WARNING) << "Per-stream snapshot GC skipped/failed: source="
                         << source_id_ << ", deleted=" << deleted
                         << ", err=" << toString(gc_err);
        } else if (deleted > 0) {
            LOG(INFO) << "Reclaimed old per-stream snapshot prefixes: source="
                      << source_id_ << ", deleted=" << deleted;
        }
    }
    if (pruning_options_.enabled) PrunePublishedSnapshots(*lease);
    return ErrorCode::OK;
}

void BatchOpLogStreamCompactor::PrunePublishedSnapshots(
    const SnapshotMaintenanceLease& lease) {
    const auto cancelled = [this, &lease] {
        return StopRequested() || !lease.IsHeld();
    };
    for (;;) {
        if (replication_options_.required) {
            std::string latest_json;
            std::string fallback_json;
            ErrorCode read_err = backend_.Get(
                ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_, source_id_),
                latest_json);
            if (read_err != ErrorCode::OK) return;
            read_err = backend_.Get(
                ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_, source_id_),
                fallback_json);
            if (read_err != ErrorCode::OK &&
                read_err != ErrorCode::ETCD_KEY_NOT_EXIST) {
                return;
            }
            const bool retained =
                replication_options_.retain &&
                replication_options_.retain(
                    lease.owner_token(), latest_json,
                    read_err == ErrorCode::OK ? fallback_json : "");
            if (!retained) {
                replication_pending_ = true;
                LOG(WARNING) << "Per-stream pruning paused until a remote "
                                "snapshot replica is retained: source="
                             << source_id_;
                return;
            }
            replication_pending_ = false;
        }
        BatchOpLogPruningCoordinator pruning(
            backend_, object_store_, cluster_id_, snapshot_root_, source_id_);
        const ErrorCode err =
            pruning.Run(lease, cancelled, UINT64_MAX, {}, true,
                        pruning_options_.max_batches_per_round);
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "Per-stream OpLog pruning deferred: source="
                         << source_id_ << ", err=" << toString(err);
            return;
        }
        std::string fallback;
        if (backend_.Get(
                ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_, source_id_),
                fallback) != ErrorCode::OK) {
            return;
        }
        const auto descriptor =
            ha::DecodeBatchOpLogSnapshotDescriptor(fallback);
        if (!descriptor) return;
        std::string floor_value;
        const ErrorCode floor_err =
            backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                             cluster_id_, source_id_),
                         floor_value);
        if (floor_err != ErrorCode::OK) return;
        uint64_t floor = 0;
        const auto parsed = std::from_chars(
            floor_value.data(), floor_value.data() + floor_value.size(), floor);
        if (parsed.ec != std::errc() ||
            parsed.ptr != floor_value.data() + floor_value.size()) {
            return;
        }
        if (floor >= descriptor->last_included_batch_id) return;
        WaitFor(pruning_options_.round_interval);
        if (cancelled()) return;
    }
}

void BatchOpLogStreamCompactor::SchedulerLoop() {
    for (;;) {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            const auto delay = std::chrono::seconds(
                snapshot_interval_seconds_ == 0 ? 1
                                                : snapshot_interval_seconds_);
            if (cv_.wait_for(lock, delay, [this] { return stop_requested_; })) {
                return;
            }
        }
        try {
            const ErrorCode err = RunOnce();
            if (err != ErrorCode::OK &&
                err != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                LOG(WARNING) << "Stream snapshot compactor cycle failed, "
                                "source="
                             << source_id_ << ", err=" << toString(err);
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Stream snapshot compactor threw: " << e.what();
        } catch (...) {
            LOG(WARNING) << "Stream snapshot compactor threw unknown error";
        }
    }
}

}  // namespace mooncake
