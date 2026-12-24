#include "ha/snapshot/batch_oplog/batch_oplog_stream_compactor.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ylt/struct_json/json_writer.h>
#include <ylt/struct_pack.hpp>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha/standby_metadata_store.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "storage/distributed/object_replica_state.h"
#include "vsegment/vsegment_ha.h"
#include "weight_management.h"
#ifdef STORE_USE_ETCD
#include <unistd.h>

#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#endif

namespace mooncake::test {
namespace {

constexpr char kCluster[] = "stream-compactor-cluster";
const std::string kSourceA = "10.0.0.1:50051";
const std::string kSourceB = "10.0.0.2:50051";

class InMemoryHaKvBackend final : public HaKvBackend {
   public:
    ErrorCode Get(std::string_view key, std::string& value) override {
        std::function<void(const std::string&)> hook;
        ErrorCode result = ErrorCode::OK;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const std::string owned(key);
            ++get_attempts_[owned];
            if (get_batch_clock_ms_ != nullptr &&
                get_batch_advance_ms_.load() > 0 &&
                owned.find("/batches/") != std::string::npos) {
                get_batch_clock_ms_->fetch_add(get_batch_advance_ms_.load());
            }
            auto fail_it = remaining_get_failures_.find(owned);
            if (fail_it != remaining_get_failures_.end() &&
                fail_it->second != 0) {
                if (fail_it->second > 0) {
                    --fail_it->second;
                }
                result = ErrorCode::ETCD_OPERATION_ERROR;
            } else {
                auto err_it = get_errors_.find(owned);
                if (err_it != get_errors_.end()) {
                    result = err_it->second;
                } else {
                    auto it = values_.find(owned);
                    if (it == values_.end()) {
                        result = ErrorCode::ETCD_KEY_NOT_EXIST;
                    } else {
                        value = it->second;
                        result = ErrorCode::OK;
                    }
                }
            }
            if (on_key_get_) {
                hook = on_key_get_;
            }
        }
        if (hook) {
            hook(std::string(key));
        }
        return result;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        PutLocked(std::string(key), std::string(value));
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::function<void()> batch_hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (on_batch_range_ &&
                begin_key.find("/batches/") != std::string_view::npos) {
                batch_hook = std::move(on_batch_range_);
                on_batch_range_ = nullptr;
            }
        }
        if (batch_hook) {
            batch_hook();  // outside lock: may append batches via Put
        }
        std::lock_guard<std::mutex> lock(mutex_);
        range_calls_.fetch_add(1);
        // Only batch-page reads (limit > 1), not prefix sanity probes
        // (limit=1).
        if (limit > 1 &&
            begin_key.find("/batches/") != std::string_view::npos &&
            range_fail_remaining_.load() > 0) {
            int cur = range_fail_remaining_.load();
            while (cur > 0 &&
                   !range_fail_remaining_.compare_exchange_weak(cur, cur - 1)) {
            }
            if (cur > 0) {
                return ErrorCode::ETCD_OPERATION_ERROR;
            }
        }
        kvs.clear();
        for (auto it = values_.lower_bound(std::string(begin_key));
             it != values_.end() && std::string_view(it->first) < end_key;
             ++it) {
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
            kvs.push_back({it->first, it->second});
        }
        return ErrorCode::OK;
    }

    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++delete_range_calls_;
        for (auto it = values_.lower_bound(std::string(begin_key));
             it != values_.end() && std::string_view(it->first) < end_key;) {
            create_revisions_.erase(it->first);
            it = values_.erase(it);
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& compare : txn.compares) {
            const auto it = values_.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != values_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (compare.kind == KvCompareKind::kCreateRevisionEquals) {
                auto rev = create_revisions_.find(compare.key);
                if (it == values_.end() || rev == create_revisions_.end() ||
                    rev->second != compare.expected_revision) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == values_.end() ||
                       it->second != compare.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            PutLocked(put.key, put.value);
        }
        if (lose_next_txn_response_after_commit_) {
            lose_next_txn_response_after_commit_ = false;
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
        return ErrorCode::OK;
    }

    void LoseNextTxnResponseAfterCommit() {
        lose_next_txn_response_after_commit_ = true;
    }

    void SetGetError(const std::string& key, ErrorCode error) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (error == ErrorCode::OK) {
            get_errors_.erase(key);
        } else {
            get_errors_[key] = error;
        }
    }

    EtcdRevisionId CreateRevision(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = create_revisions_.find(key);
        return it == create_revisions_.end() ? 0 : it->second;
    }

    // times < 0 fails forever until cleared.
    void SetGetTransientFailures(const std::string& key, int times) {
        std::lock_guard<std::mutex> lock(mutex_);
        remaining_get_failures_[key] = times;
    }

    size_t GetAttempts(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = get_attempts_.find(key);
        return it == get_attempts_.end() ? 0 : it->second;
    }

    void SetBatchGetClockAdvance(std::atomic<int64_t>* clock_ms,
                                 int64_t delta_ms) {
        get_batch_clock_ms_ = clock_ms;
        get_batch_advance_ms_.store(delta_ms);
    }

    void SetBatchRangeTransientFailures(int count) {
        range_fail_remaining_.store(count);
    }

    void SetOnKeyGetHook(std::function<void(const std::string&)> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_key_get_ = std::move(hook);
    }

    void SetOnNextBatchRangeHook(std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_batch_range_ = std::move(hook);
    }

    size_t delete_range_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return delete_range_calls_;
    }

    size_t BatchCount(const std::string& source_id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string prefix =
            std::string("/oplog/") + kCluster + "/" + source_id + "/batches/";
        size_t count = 0;
        for (const auto& [key, _] : values_) {
            if (key.starts_with(prefix)) {
                ++count;
            }
        }
        return count;
    }

   private:
    void PutLocked(const std::string& key, const std::string& value) {
        if (!values_.contains(key)) {
            create_revisions_[key] = next_create_revision_++;
        }
        values_[key] = value;
    }

    mutable std::mutex mutex_;
    std::map<std::string, std::string> values_;
    std::map<std::string, EtcdRevisionId> create_revisions_;
    std::map<std::string, ErrorCode> get_errors_;
    std::map<std::string, int> remaining_get_failures_;
    std::function<void(const std::string&)> on_key_get_;
    std::function<void()> on_batch_range_;
    mutable std::map<std::string, size_t> get_attempts_;
    std::atomic<int> range_calls_{0};
    std::atomic<int64_t>* get_batch_clock_ms_{nullptr};
    std::atomic<int64_t> get_batch_advance_ms_{0};
    std::atomic<int> range_fail_remaining_{0};
    bool lose_next_txn_response_after_commit_{false};
    EtcdRevisionId next_create_revision_{1};
    size_t delete_range_calls_{0};
};

class FaultObjectStore final : public SnapshotObjectStore {
   public:
    explicit FaultObjectStore(SnapshotObjectStore& inner) : inner_(inner) {}

    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        ++upload_calls_;
        if (fail_writes_.load()) {
            return tl::make_unexpected("injected transient upload failure");
        }
        return inner_.UploadBuffer(key, buffer);
    }

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        const bool is_chunk = key.find("/objects/") != std::string::npos;
        if (is_chunk) {
            chunk_download_attempts_.fetch_add(1);
            std::lock_guard<std::mutex> lock(chunk_keys_mutex_);
            chunk_download_keys_.push_back(key);
        }
        if (download_clock_ms_ != nullptr && download_advance_ms_.load() > 0 &&
            is_chunk) {
            download_clock_ms_->fetch_add(download_advance_ms_.load());
        }
        if (ConsumeDownloadFailure(key) || ConsumeReadFailure()) {
            if (is_chunk) {
                chunk_download_failures_.fetch_add(1);
            }
            return tl::make_unexpected("injected transient download failure");
        }
        return inner_.DownloadBuffer(key, buffer);
    }

    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& data) override {
        ++upload_calls_;
        if (fail_writes_.load()) {
            return tl::make_unexpected("injected transient upload failure");
        }
        return inner_.UploadString(key, data);
    }

    tl::expected<void, std::string> DownloadString(const std::string& key,
                                                   std::string& data) override {
        if (fail_reads_.load()) {
            return tl::make_unexpected("injected transient download failure");
        }
        return inner_.DownloadString(key, data);
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        return inner_.DeleteObjectsWithPrefix(prefix);
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix,
        std::vector<std::string>& object_keys) override {
        return inner_.ListObjectsWithPrefix(prefix, object_keys);
    }

    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        inspect_calls_.fetch_add(1);
        if (ConsumeReadFailure()) {
            return tl::make_unexpected("injected transient inspect failure");
        }
        return inner_.InspectObject(key);
    }

    bool IsNotFoundError(const std::string& error) const override {
        return inner_.IsNotFoundError(error);
    }

    std::string GetConnectionInfo() const override {
        return inner_.GetConnectionInfo();
    }

    void SetFailReads(bool value) { fail_reads_.store(value); }

    void SetReadFailureCount(int count) { read_fail_remaining_.store(count); }

    void SetDownloadClockAdvance(std::atomic<int64_t>* clock_ms,
                                 int64_t delta_ms) {
        download_clock_ms_ = clock_ms;
        download_advance_ms_.store(delta_ms);
    }

    // key_substr e.g. "/objects/2.bin"; times < 0 fails forever.
    void SetDownloadFailure(const std::string& key_substr, int times) {
        fail_download_substr_ = key_substr;
        download_fail_remaining_.store(times);
    }

    size_t upload_calls() const { return upload_calls_.load(); }

    size_t inspect_calls() const { return inspect_calls_.load(); }
    size_t chunk_download_attempts() const {
        return chunk_download_attempts_.load();
    }
    size_t chunk_download_failures() const {
        return chunk_download_failures_.load();
    }
    std::vector<std::string> chunk_download_keys() const {
        std::lock_guard<std::mutex> lock(chunk_keys_mutex_);
        return chunk_download_keys_;
    }
    void ClearChunkDownloadKeys() {
        std::lock_guard<std::mutex> lock(chunk_keys_mutex_);
        chunk_download_keys_.clear();
    }

   private:
    bool ConsumeDownloadFailure(const std::string& key) {
        if (fail_download_substr_.empty() ||
            key.find(fail_download_substr_) == std::string::npos) {
            return false;
        }
        int current = download_fail_remaining_.load();
        if (current < 0) {
            return true;
        }
        while (current > 0) {
            if (download_fail_remaining_.compare_exchange_weak(current,
                                                               current - 1)) {
                return true;
            }
        }
        return false;
    }

    bool ConsumeReadFailure() {
        if (fail_reads_.load()) {
            return true;
        }
        int current = read_fail_remaining_.load();
        while (current > 0) {
            if (read_fail_remaining_.compare_exchange_weak(current,
                                                           current - 1)) {
                return true;
            }
        }
        return false;
    }

    SnapshotObjectStore& inner_;
    std::atomic<bool> fail_reads_{false};
    std::atomic<bool> fail_writes_{false};
    std::atomic<int> read_fail_remaining_{0};
    std::string fail_download_substr_;
    std::atomic<int> download_fail_remaining_{0};
    std::atomic<int64_t>* download_clock_ms_{nullptr};
    std::atomic<int64_t> download_advance_ms_{0};
    std::atomic<size_t> upload_calls_{0};
    std::atomic<size_t> inspect_calls_{0};
    std::atomic<size_t> chunk_download_attempts_{0};
    std::atomic<size_t> chunk_download_failures_{0};
    mutable std::mutex chunk_keys_mutex_;
    std::vector<std::string> chunk_download_keys_;
};

OpLogEntry MakeEntry(OpType type, const std::string& key, std::string payload) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = "default";
    entry.object_key = key;
    entry.payload = std::move(payload);
    return entry;
}

OpLogEntry MakePutEntry(const std::string& key, uint64_t size,
                        ReplicaID replica_id, const std::string& endpoint) {
    MetadataPayload payload;
    payload.client_id = {1, 2};
    payload.size = size;
    Replica::Descriptor replica;
    replica.id = replica_id;
    replica.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor mem_desc;
    mem_desc.buffer_descriptor.transport_endpoint_ = endpoint;
    mem_desc.buffer_descriptor.buffer_address_ = 0x100000 + size;
    mem_desc.buffer_descriptor.size_ = size;
    replica.descriptor_variant = mem_desc;
    payload.replicas = {replica};
    return MakeEntry(OpType::PUT_END, key,
                     struct_pack::serialize<std::string>(payload));
}

OpLogEntry MakeRemoveEntry(const std::string& key) {
    return MakeEntry(OpType::REMOVE, key, "");
}

OpLogEntry MakeSegmentMountEntry(const std::string& endpoint,
                                 uint64_t capacity) {
    SegmentMountOp op{endpoint, endpoint, capacity, true, ""};
    return MakeEntry(OpType::SEGMENT_MOUNT, endpoint,
                     struct_pack::serialize<std::string>(op));
}

OpLogEntry MakeSegmentUnmountEntry(const std::string& endpoint) {
    SegmentUnmountOp op{endpoint};
    return MakeEntry(OpType::SEGMENT_UNMOUNT, endpoint,
                     struct_pack::serialize<std::string>(op));
}

OpLogEntry MakeVSegmentEntry(const std::string& partition_id,
                             uint64_t revision) {
    vsegment::PartitionVSegmentSnapshot state;
    state.partition_id = partition_id;
    state.config_generation = revision;
    state.route_epoch = 1;
    state.metadata_revision = revision;
    vsegment::VSegmentOpLogRecord record;
    record.partition_id = partition_id;
    record.route_epoch = 1;
    record.metadata_revision = revision;
    record.mutation = "checkpoint";
    record.state = state;
    record.full_state = true;
    std::string json;
    struct_json::to_json(record, json);
    return MakeEntry(OpType::VSEGMENT_STATE, partition_id, std::move(json));
}

ObjectReplicaTarget MakeStorageTarget() {
    return {"s3", "http://localhost:9000", "objects", "us-east-1", "test/",
            true};
}

ObjectUploadRecord MakeUploadRecord(const std::string& key,
                                    ReplicaID replica_id) {
    ObjectUploadRecord record;
    record.target = MakeStorageTarget();
    record.tenant_id = "default";
    record.key = key;
    record.writer = {3, 4};
    record.replica_id = replica_id;
    record.object.object_key = "uploads/" + key;
    record.object.object_size = 4096;
    record.phase = ObjectUploadPhase::AUTHORIZED;
    return record;
}

OpLogEntry MakeObjectStoragePrepare(const std::string& key,
                                    ReplicaID replica_id) {
    auto record = MakeUploadRecord(key, replica_id);
    ObjectReplicaMutation mutation{record.target, {record}, {}, "", false};
    return MakeEntry(OpType::OBJECT_STORAGE_MUTATION, key,
                     struct_pack::serialize<std::string>(mutation));
}

OpLogEntry MakeObjectStorageCommit(const std::string& key,
                                   ReplicaID replica_id) {
    auto record = MakeUploadRecord(key, replica_id);
    record.phase = ObjectUploadPhase::UPLOADED;
    record.upload_finished = true;

    MetadataPayload payload;
    payload.client_id = {3, 4};
    payload.size = 4096;
    Replica::Descriptor replica;
    replica.id = replica_id;
    replica.status = ReplicaStatus::COMPLETE;
    replica.descriptor_variant = DiskDescriptor{"disk-1", 4096};
    payload.replicas = {replica};

    ObjectReplicaMutation mutation{record.target,
                                   {record},
                                   {},
                                   struct_pack::serialize<std::string>(payload),
                                   false};
    return MakeEntry(OpType::OBJECT_STORAGE_MUTATION, key,
                     struct_pack::serialize<std::string>(mutation));
}

struct FullState {
    std::vector<StandbyObjectEntry> objects;
    std::vector<StandbySegmentInfo> segments;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
    WeightMetadataSnapshot weights;
    ObjectReplicaSnapshot object_storage;
};

void ExpectSameObjectStorageTarget(const ObjectReplicaTarget& e,
                                   const ObjectReplicaTarget& a) {
    EXPECT_EQ(e.provider, a.provider);
    EXPECT_EQ(e.endpoint, a.endpoint);
    EXPECT_EQ(e.bucket, a.bucket);
    EXPECT_EQ(e.region, a.region);
    EXPECT_EQ(e.prefix, a.prefix);
    EXPECT_EQ(e.path_style, a.path_style);
}

void ExpectSameObjectStorage(const ObjectReplicaSnapshot& expected,
                             const ObjectReplicaSnapshot& actual) {
    ASSERT_EQ(expected.target.has_value(), actual.target.has_value());
    if (expected.target.has_value() && actual.target.has_value()) {
        ExpectSameObjectStorageTarget(*expected.target, *actual.target);
    }
    ASSERT_EQ(expected.records.size(), actual.records.size());
    auto e_records = expected.records;
    auto a_records = actual.records;
    const auto by_key = [](const ObjectUploadRecord& x,
                           const ObjectUploadRecord& y) {
        return std::tie(x.object.object_key, x.replica_id, x.tenant_id, x.key) <
               std::tie(y.object.object_key, y.replica_id, y.tenant_id, y.key);
    };
    std::sort(e_records.begin(), e_records.end(), by_key);
    std::sort(a_records.begin(), a_records.end(), by_key);
    for (size_t i = 0; i < e_records.size(); ++i) {
        const auto& e = e_records[i];
        const auto& a = a_records[i];
        ExpectSameObjectStorageTarget(e.target, a.target);
        EXPECT_EQ(e.tenant_id, a.tenant_id);
        EXPECT_EQ(e.key, a.key);
        EXPECT_EQ(e.writer.first, a.writer.first);
        EXPECT_EQ(e.writer.second, a.writer.second);
        EXPECT_EQ(e.replica_id, a.replica_id);
        EXPECT_EQ(e.object.object_key, a.object.object_key);
        EXPECT_EQ(e.object.object_size, a.object.object_size);
        EXPECT_EQ(e.phase, a.phase);
        EXPECT_EQ(e.not_before_ms, a.not_before_ms);
        EXPECT_EQ(e.upload_finished, a.upload_finished);
    }
}

void ExpectSameWeights(const WeightMetadataSnapshot& expected,
                       const WeightMetadataSnapshot& actual) {
    EXPECT_EQ(expected.schema_version, actual.schema_version);
    EXPECT_EQ(expected.metadata.size(), actual.metadata.size());
    EXPECT_EQ(expected.leases.size(), actual.leases.size());
    EXPECT_EQ(expected.operations.size(), actual.operations.size());
    EXPECT_EQ(expected.next_lease_id, actual.next_lease_id);
    EXPECT_EQ(expected.next_operation_id, actual.next_operation_id);
    EXPECT_EQ(expected, actual);
}

void ExpectSameStreamState(const FullState& expected, const FullState& actual) {
    auto e_objects = expected.objects;
    auto a_objects = actual.objects;
    std::sort(
        e_objects.begin(), e_objects.end(), [](const auto& a, const auto& b) {
            return std::tie(a.tenant_id, a.key) < std::tie(b.tenant_id, b.key);
        });
    std::sort(
        a_objects.begin(), a_objects.end(), [](const auto& a, const auto& b) {
            return std::tie(a.tenant_id, a.key) < std::tie(b.tenant_id, b.key);
        });
    EXPECT_EQ(EncodeBatchOpLogSnapshotObjectChunk(0, e_objects),
              EncodeBatchOpLogSnapshotObjectChunk(0, a_objects));

    auto e_segments = expected.segments;
    auto a_segments = actual.segments;
    std::sort(e_segments.begin(), e_segments.end(),
              [](const auto& a, const auto& b) {
                  return a.transport_endpoint < b.transport_endpoint;
              });
    std::sort(a_segments.begin(), a_segments.end(),
              [](const auto& a, const auto& b) {
                  return a.transport_endpoint < b.transport_endpoint;
              });
    EXPECT_EQ(EncodeBatchOpLogSnapshotSegments(e_segments),
              EncodeBatchOpLogSnapshotSegments(a_segments));

    auto e_vseg = expected.vsegments;
    auto a_vseg = actual.vsegments;
    std::sort(e_vseg.begin(), e_vseg.end(), [](const auto& a, const auto& b) {
        return a.partition_id < b.partition_id;
    });
    std::sort(a_vseg.begin(), a_vseg.end(), [](const auto& a, const auto& b) {
        return a.partition_id < b.partition_id;
    });
    EXPECT_EQ(EncodeBatchOpLogSnapshotVSegmentPartitions(e_vseg),
              EncodeBatchOpLogSnapshotVSegmentPartitions(a_vseg));
}

FullState ReplayFromScratch(HaKvBackend& backend,
                            const std::string& source_id) {
    StandbyMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    std::unordered_map<std::string, vsegment::PartitionVSegmentSnapshot>
        vsegments;
    applier.SetVSegmentStateHandler([&vsegments](const OpLogEntry& entry) {
        std::string detail;
        return vsegment::ApplyVSegmentStateEntry(entry, vsegments, &detail) ==
               ErrorCode::OK;
    });
    OpLogBatchStandbyReader reader(kCluster, backend, applier, source_id);
    bool caught_up = false;
    for (int round = 0; round < 64; ++round) {
        auto poll = reader.PollOnce();
        EXPECT_EQ(ErrorCode::OK, poll.error);
        if (!poll.durable_prefix_present) {
            break;
        }
        if (poll.applied_entries == 0 && applier.GetExpectedSequenceId() - 1 ==
                                             poll.durable_prefix.last_seq) {
            caught_up = true;
            break;
        }
    }
    EXPECT_TRUE(caught_up);

    FullState state;
    metadata.Snapshot(state.objects);
    state.segments = applier.GetSegmentRegistry().GetAllSegments();
    for (auto& [id, s] : vsegments) {
        (void)id;
        state.vsegments.push_back(std::move(s));
    }
    state.weights = metadata.SnapshotWeightMetadata();
    state.object_storage = metadata.SnapshotObjectReplicas();
    return state;
}

std::shared_ptr<MasterService> MakeService(bool enable_snapshot,
                                           HaKvBackend& backend,
                                           SnapshotObjectStore* store) {
    auto cfg = MasterServiceConfig::builder()
                   .set_enable_ha(true)
                   .set_enable_oplog(true)
                   .set_weight_management_oplog_capability_confirmed(true)
                   .set_cluster_id(kCluster)
                   .build();
    cfg.ha_backend_type = "etcd";
    cfg.ha_backend_connstring.clear();
    cfg.master_id = kSourceA;
    cfg.enable_oplog_snapshot = enable_snapshot;
    cfg.snapshot_object_store_type = "local";
    cfg.snapshot_chunk_object_count = 3;
    cfg.snapshot_interval_seconds = 60;
    auto service = std::make_shared<MasterService>(cfg);
    EXPECT_EQ(ErrorCode::OK,
              MasterServiceTestPeer(*service).SetBatchOpLogBackendForTesting(
                  std::shared_ptr<HaKvBackend>(&backend, [](HaKvBackend*) {})));
    service->StopBatchOpLogWriter();
    if (store != nullptr) {
        MasterServiceTestPeer(*service).SetSnapshotObjectStoreForTesting(
            std::shared_ptr<SnapshotObjectStore>(store,
                                                 [](SnapshotObjectStore*) {}));
    }
    return service;
}

struct FakeClock {
    std::atomic<int64_t> now_ms{0};
    std::atomic<int> sleep_calls{0};

    std::chrono::steady_clock::time_point Now() const {
        return std::chrono::steady_clock::time_point{} +
               std::chrono::milliseconds(now_ms.load());
    }

    void Sleep(std::chrono::milliseconds duration) {
        ++sleep_calls;
        now_ms.fetch_add(duration.count());
    }
};

void AttachFakeClock(MasterService& service,
                     const std::shared_ptr<FakeClock>& clock) {
    MasterServiceTestPeer(service).SetOpLogRecoveryClockAndSleepForTesting(
        [clock] { return clock->Now(); },
        [clock](std::chrono::milliseconds d) { clock->Sleep(d); });
}

tl::expected<FullState, ErrorCode> RecoverViaService(
    MasterService& service, const std::string& source_id, bool* present_out) {
    bool ignored = false;
    bool& present = present_out ? *present_out : ignored;
    std::vector<StandbyObjectEntry> objects;
    std::vector<StandbySegmentInfo> segments;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
    const ErrorCode err = service.RecoverStateFromOpLogStream(
        source_id, present, objects, segments, vsegments);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    FullState state;
    state.objects = std::move(objects);
    state.segments = std::move(segments);
    state.vsegments = std::move(vsegments);
    return state;
}

WeightMetadataSnapshot MakeSampleWeightSnapshot() {
    WeightRevisionMetadata metadata;
    metadata.identity = {"default", "production", "llama-70b", "step-100", 7};
    metadata.manifest = {
        .manifest_key = MakeWeightManifestKey(metadata.identity),
        .manifest_sha256 = std::string(64, 'a'),
        .payload_group_id = MakeWeightPayloadGroupId(metadata.identity),
        .payload_keys_sha256 = std::string(64, 'b'),
        .payload_count = 2,
        .logical_bytes = 2048,
    };
    metadata.availability = WeightAvailabilityState::READY;
    metadata.residency = WeightResidencyState::HOT;
    metadata.policy = {.preferred_residency = WeightResidencyState::HOT,
                       .migration_mode = WeightMigrationMode::MANUAL};
    metadata.affinity_count = 2;
    metadata.affinity_digest = std::string(64, 'c');
    metadata.observed_hot_ratio = 1.0;
    metadata.metadata_generation = 2;
    metadata.created_at_ms = 100;
    metadata.updated_at_ms = 200;

    WeightMetadataSnapshot snapshot;
    snapshot.leases.push_back({
        .lease_id = 42,
        .identity = metadata.identity,
        .holder = "worker-0",
        .expires_at_ms = std::numeric_limits<uint64_t>::max(),
        .fenced_metadata_generation = 2,
    });
    snapshot.next_lease_id = 43;
    snapshot.metadata.push_back(metadata);
    return snapshot;
}

class StreamCompactorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char pattern[] = "/tmp/mooncake-stream-compactor-XXXXXX";
        const char* dir = mkdtemp(pattern);
        ASSERT_NE(nullptr, dir);
        root_ = dir;
        store_ = std::make_unique<LocalFileSnapshotObjectStore>(root_);
        fault_store_ = std::make_unique<FaultObjectStore>(*store_);
    }

    void TearDown() override {
        fault_store_.reset();
        store_.reset();
        std::filesystem::remove_all(root_);
    }

    BatchOpLogStreamCompactor::LeaseFactory LeaseFactoryFor(
        const std::string& source_id, uint64_t lease_seed) {
        auto counter = std::make_shared<int>(0);
        return [this, source_id, lease_seed, counter]() {
            const std::string token =
                std::to_string(lease_seed + (++(*counter)));
            const std::string lock_key =
                ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, source_id);
            backend_.Put(lock_key, token);
            const auto revision = backend_.CreateRevision(lock_key);
            return SnapshotMaintenanceLease::MakeForTesting(
                kCluster, token, revision, source_id);
        };
    }

    std::unique_ptr<BatchOpLogStreamCompactor> MakeCompactor(
        const std::string& source_id) {
        return std::make_unique<BatchOpLogStreamCompactor>(
            backend_, *fault_store_, kCluster, source_id,
            /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
            LeaseFactoryFor(source_id, source_id == kSourceA ? 100 : 300));
    }

    uint64_t AppendBatch(const std::string& source_id,
                         std::vector<OpLogEntry> entries) {
        ++batch_counters_[source_id];
        const uint64_t batch_id = batch_counters_[source_id];
        uint64_t& next_seq = next_seq_[source_id];
        if (next_seq == 0) {
            next_seq = 1;
        }
        OpLogBatchRecord batch;
        batch.batch_id = batch_id;
        for (auto& entry : entries) {
            entry.sequence_id = next_seq++;
            entry.checksum = ComputeOpLogChecksum(entry.payload);
            batch.entries.push_back(std::move(entry));
        }
        batch.first_seq = batch.entries.front().sequence_id;
        batch.last_seq = batch.entries.back().sequence_id;
        EXPECT_EQ(
            ErrorCode::OK,
            backend_.Put(BuildBatchRecordKey(kCluster, batch_id, source_id),
                         EncodeOpLogBatchRecord(batch)));
        EXPECT_EQ(
            ErrorCode::OK,
            backend_.Put(BuildDurablePrefixKey(kCluster, source_id),
                         EncodeDurablePrefix({.batch_id = batch_id,
                                              .last_seq = batch.last_seq})));
        return batch_id;
    }

    void VerifySnapshotBaselineEquivalent(const std::string& source_id) {
        const std::string root =
            ha::BuildBatchOpLogSnapshotRoot(kCluster, source_id);
        BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_,
                                            root, source_id);
        StandbyMetadataStore snap_meta;
        StandbySegmentRegistry snap_reg;
        auto res = provider.RestoreBaseline(snap_meta, snap_reg);
        ASSERT_TRUE(res.has_value());
        EXPECT_TRUE(res->from_snapshot);
        const FullState expected = ReplayFromScratch(backend_, source_id);
        FullState actual;
        snap_meta.Snapshot(actual.objects);
        actual.segments = snap_reg.GetAllSegments();
        actual.vsegments = res->vsegment_partitions;
        ExpectSameStreamState(expected, actual);
        ExpectSameWeights(expected.weights, snap_meta.SnapshotWeightMetadata());
        ExpectSameObjectStorage(expected.object_storage,
                                snap_meta.SnapshotObjectReplicas());
    }

    uint64_t BatchIdOf(const std::string& source_id) const {
        auto it = batch_counters_.find(source_id);
        return it == batch_counters_.end() ? 0 : it->second;
    }

    std::string root_;
    InMemoryHaKvBackend backend_;
    std::unique_ptr<LocalFileSnapshotObjectStore> store_;
    std::unique_ptr<FaultObjectStore> fault_store_;

   private:
    std::map<std::string, uint64_t> next_seq_;
    std::map<std::string, uint64_t> batch_counters_;
};

}  // namespace

TEST_F(StreamCompactorTest, RemoteRetentionGatesOldSnapshotGc) {
    BatchOpLogStreamCompactorGcOptions gc;
    gc.enabled = true;
    BatchOpLogStreamCompactorReplicationOptions replication;
    replication.required = true;
    size_t calls = 0;
    std::vector<std::string> fallbacks;
    replication.retain = [&](std::string_view, std::string_view,
                             std::string_view fallback) {
        ++calls;
        fallbacks.emplace_back(fallback);
        return calls >= 3;
    };
    // GC requires the local base path for its cross-process lock.
    BatchOpLogStreamCompactor compactor(
        backend_, *store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), gc, {}, replication);
    const std::string first_manifest = ha::BuildBatchOpLogSnapshotManifestKey(
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA), "1-101");
    std::string contents;

    AppendBatch(kSourceA, {MakeRemoveEntry("key-1")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_TRUE(fault_store_->DownloadString(first_manifest, contents));
    EXPECT_TRUE(fallbacks.back().empty());

    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_EQ(2u, calls);
    EXPECT_TRUE(fault_store_->DownloadString(first_manifest, contents));

    AppendBatch(kSourceA, {MakeRemoveEntry("key-2")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_TRUE(fault_store_->DownloadString(first_manifest, contents));
    ASSERT_TRUE(ha::DecodeBatchOpLogSnapshotDescriptor(fallbacks.back()));

    AppendBatch(kSourceA, {MakeRemoveEntry("key-3")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_FALSE(fault_store_->DownloadString(first_manifest, contents));
    std::string fallback;
    ASSERT_EQ(
        ErrorCode::OK,
        backend_.Get(ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, kSourceA),
                     fallback));
    const auto fallback_descriptor =
        ha::DecodeBatchOpLogSnapshotDescriptor(fallback);
    ASSERT_TRUE(fallback_descriptor);
    EXPECT_EQ(2u, fallback_descriptor->last_included_batch_id);
}

TEST_F(StreamCompactorTest, PruningWaitsForRemoteRetentionAndRetriesWhileIdle) {
    BatchOpLogStreamCompactorReplicationOptions replication;
    replication.required = true;
    bool retain = false;
    replication.retain = [&](std::string_view, std::string_view,
                             std::string_view) { return retain; };
    BatchOpLogStreamCompactorPruningOptions pruning;
    pruning.enabled = true;
    pruning.max_batches_per_round = 1;
    pruning.round_interval = std::chrono::milliseconds(0);
    BatchOpLogStreamCompactor compactor(
        backend_, *fault_store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, {}, replication, pruning);

    AppendBatch(kSourceA, {MakeRemoveEntry("key-1")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    AppendBatch(kSourceA, {MakeRemoveEntry("key-2")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_EQ(2u, backend_.BatchCount(kSourceA));
    std::string floor;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor));

    retain = true;
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_EQ(1u, backend_.BatchCount(kSourceA));
    ASSERT_EQ(ErrorCode::OK,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor));
    EXPECT_EQ("1", floor);
}

TEST_F(StreamCompactorTest, SingleHostPruningStartsWithTwoSnapshots) {
    BatchOpLogStreamCompactorPruningOptions pruning;
    pruning.enabled = true;
    pruning.max_batches_per_round = 1;
    pruning.round_interval = std::chrono::milliseconds(0);
    BatchOpLogStreamCompactor compactor(
        backend_, *store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, {}, {}, pruning);

    AppendBatch(kSourceA, {MakeRemoveEntry("key-1")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_EQ(1u, backend_.BatchCount(kSourceA));
    AppendBatch(kSourceA, {MakeRemoveEntry("key-2")});
    EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_EQ(1u, backend_.BatchCount(kSourceA));
    std::string floor;
    ASSERT_EQ(ErrorCode::OK,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor));
    EXPECT_EQ("1", floor);
    const auto root = ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const auto has_manifest = [&](const std::string& id) {
        std::string contents;
        return static_cast<bool>(store_->DownloadString(
            ha::BuildBatchOpLogSnapshotManifestKey(root, id), contents));
    };
    ASSERT_TRUE(has_manifest("1-101"));
    AppendBatch(kSourceA, {MakeRemoveEntry("key-3")});
    ASSERT_EQ(ErrorCode::OK, compactor.RunOnce());
    EXPECT_FALSE(has_manifest("1-101"));
    EXPECT_TRUE(has_manifest("2-102"));
    EXPECT_TRUE(has_manifest("3-103"));
}

TEST_F(StreamCompactorTest, RetainedReplicaRestoresAfterSourceLoss) {
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    LocalFileSnapshotObjectStore replica(root_ + "/replica");
    BatchOpLogStreamCompactorReplicationOptions replication;
    replication.required = true;
    replication.retain = [&](std::string_view, std::string_view latest,
                             std::string_view fallback) {
        const auto copy = [&](std::string_view pointer) {
            return RetainBatchOpLogSnapshot(*store_, replica, root,
                                            std::string(pointer),
                                            [] { return false; });
        };
        return copy(latest) && (fallback.empty() || copy(fallback));
    };
    BatchOpLogStreamCompactorPruningOptions pruning;
    pruning.enabled = true;
    pruning.round_interval = std::chrono::milliseconds(0);
    BatchOpLogStreamCompactor compactor(
        backend_, *fault_store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, {}, replication, pruning);
    AppendBatch(kSourceA, {MakePutEntry("key-1", 1024, 11, "seg-1")});
    ASSERT_EQ(ErrorCode::OK, compactor.RunOnce());
    AppendBatch(kSourceA, {MakePutEntry("key-2", 2048, 12, "seg-1")});
    ASSERT_EQ(ErrorCode::OK, compactor.RunOnce());
    std::string ignored;
    ASSERT_EQ(
        ErrorCode::ETCD_KEY_NOT_EXIST,
        backend_.Get(BuildBatchRecordKey(kCluster, 1, kSourceA), ignored));
    ASSERT_TRUE(store_->DeleteObjectsWithPrefix(root));

    BatchOpLogSnapshotProvider provider(kCluster, backend_, replica, root,
                                        kSourceA);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    auto restored = provider.RestoreBaseline(metadata, registry);
    ASSERT_TRUE(restored) << toString(restored.error());
    EXPECT_TRUE(restored->from_snapshot);
    EXPECT_EQ(2u, restored->last_applied_batch_id);
    EXPECT_EQ(2u, metadata.GetKeyCount());
    const auto first = metadata.GetMetadata("key-1");
    const auto second = metadata.GetMetadata("key-2");
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_EQ(1024u, first->size);
    EXPECT_EQ(2048u, second->size);

    // With the source and batch 1 gone, only the retained fallback plus
    // batch 2 can reconstruct both objects if the latest manifest is lost.
    std::string latest;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest));
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(latest);
    ASSERT_TRUE(descriptor);
    ASSERT_TRUE(replica.UploadString(descriptor->manifest_key, "corrupted"));
    StandbyMetadataStore replayed;
    StandbySegmentRegistry replayed_registry;
    const auto recovered =
        provider.RestoreBaseline(replayed, replayed_registry);
    ASSERT_TRUE(recovered) << toString(recovered.error());
    EXPECT_TRUE(recovered->from_snapshot);
    EXPECT_EQ(2u, recovered->last_applied_batch_id);
    const auto baseline = replayed.GetMetadata("key-1");
    const auto suffix = replayed.GetMetadata("key-2");
    ASSERT_TRUE(baseline);
    ASSERT_TRUE(suffix);
    EXPECT_EQ(1024u, baseline->size);
    EXPECT_EQ(2048u, suffix->size);
}

#ifdef STORE_USE_ETCD
TEST_F(StreamCompactorTest, RealEtcdContinuousWritesStayBoundedAndRecover) {
    // Compact and Defrag affect the entire etcd instance, across namespaces.
    const char* endpoints = std::getenv("MOONCAKE_TEST_DISPOSABLE_ETCD");
    if (!endpoints || !*endpoints) {
        GTEST_SKIP()
            << "Set MOONCAKE_TEST_DISPOSABLE_ETCD to an isolated endpoint";
    }
    if (EtcdHelper::ConnectToEtcdStoreClient(endpoints) != ErrorCode::OK) {
        FAIL() << "etcd is not available";
    }
    const std::string cluster =
        "stream-compactor-soak-" + std::to_string(getpid());
    const std::string source = "127.0.0.1:50051";
    const std::string root = "/oplog/" + cluster + "/";
    EtcdHaKvBackend backend;
    std::string ignored;
    const auto probe = backend.Get(root + "probe", ignored);
    if (probe != ErrorCode::OK && probe != ErrorCode::ETCD_KEY_NOT_EXIST) {
        FAIL() << "etcd is not reachable";
    }
    ASSERT_EQ(ErrorCode::OK, backend.DeleteRange(root, root + "\xff"));

    BatchOpLogStreamCompactorPruningOptions pruning;
    pruning.enabled = true;
    pruning.max_batches_per_round = 10;
    pruning.round_interval = std::chrono::milliseconds(0);
    BatchOpLogStreamCompactor compactor(backend, *fault_store_, cluster, source,
                                        /*snapshot_interval_seconds=*/60,
                                        /*chunk_object_count=*/2, {}, {}, {},
                                        {}, pruning);
    constexpr uint64_t kBatches = 60;
    for (uint64_t id = 1; id <= kBatches; ++id) {
        auto entry = MakeRemoveEntry("key");
        entry.sequence_id = id;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        OpLogBatchRecord batch;
        batch.batch_id = batch.first_seq = batch.last_seq = id;
        batch.entries.push_back(std::move(entry));
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey(cluster, id, source),
                              EncodeOpLogBatchRecord(batch)));
        ASSERT_EQ(
            ErrorCode::OK,
            backend.Put(BuildDurablePrefixKey(cluster, source),
                        EncodeDurablePrefix({.batch_id = id, .last_seq = id})));
        ASSERT_EQ(ErrorCode::OK, compactor.RunOnce()) << id;
        std::vector<KvPair> live_batches;
        ASSERT_EQ(
            ErrorCode::OK,
            backend.Range(BuildBatchRecordKey(cluster, 0, source),
                          BuildBatchRecordKey(cluster, kBatches + 1, source), 0,
                          live_batches));
        EXPECT_EQ(1u, live_batches.size()) << id;
    }

    for (uint64_t id = 1; id < kBatches; ++id) {
        EXPECT_EQ(
            ErrorCode::ETCD_KEY_NOT_EXIST,
            backend.Get(BuildBatchRecordKey(cluster, id, source), ignored))
            << id;
    }
    EXPECT_EQ(
        ErrorCode::OK,
        backend.Get(BuildBatchRecordKey(cluster, kBatches, source), ignored));
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster,
                                                                        source),
                          ignored));
    EXPECT_EQ(std::to_string(kBatches - 1), ignored);

    BatchOpLogSnapshotProvider provider(
        cluster, backend, *fault_store_,
        ha::BuildBatchOpLogSnapshotRoot(cluster, source), source);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    auto restored = provider.RestoreBaseline(metadata, registry);
    ASSERT_TRUE(restored) << toString(restored.error());
    EXPECT_TRUE(restored->from_snapshot);
    EXPECT_EQ(kBatches, restored->last_applied_batch_id);
    EXPECT_EQ(kBatches, restored->last_applied_seq);
    EXPECT_EQ(0u, metadata.GetKeyCount());
    std::string range_json;
    EtcdRevisionId current_revision = 0;
    const std::string range_end = root + "\xff";
    ASSERT_EQ(ErrorCode::OK,
              EtcdHelper::GetRangeAsJson(root.c_str(), root.size(),
                                         range_end.c_str(), range_end.size(), 1,
                                         range_json, current_revision));
    ASSERT_GT(current_revision, 0);
    ASSERT_EQ(ErrorCode::OK, EtcdHelper::Compact(current_revision));
    ASSERT_EQ(ErrorCode::OK, EtcdHelper::Defrag());
    ASSERT_EQ(ErrorCode::OK, backend.DeleteRange(root, root + "\xff"));
}
#endif

TEST_F(StreamCompactorTest, PruningOneStreamDoesNotTouchAnother) {
    BatchOpLogStreamCompactorPruningOptions pruning;
    pruning.enabled = true;
    pruning.round_interval = std::chrono::milliseconds(0);
    BatchOpLogStreamCompactor compactor_a(
        backend_, *fault_store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, {}, {}, pruning);
    BatchOpLogStreamCompactor compactor_b(
        backend_, *fault_store_, kCluster, kSourceB,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceB, 300), {}, {}, {}, pruning);

    AppendBatch(kSourceA, {MakeRemoveEntry("a-1")});
    ASSERT_EQ(ErrorCode::OK, compactor_a.RunOnce());
    AppendBatch(kSourceA, {MakeRemoveEntry("a-2")});
    ASSERT_EQ(ErrorCode::OK, compactor_a.RunOnce());
    AppendBatch(kSourceB, {MakeRemoveEntry("b-1")});
    ASSERT_EQ(ErrorCode::OK, compactor_b.RunOnce());

    std::string floor;
    ASSERT_EQ(ErrorCode::OK,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor));
    EXPECT_EQ("1", floor);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceB),
                           floor));
    EXPECT_EQ(1u, backend_.BatchCount(kSourceA));
    EXPECT_EQ(1u, backend_.BatchCount(kSourceB));
    std::string ignored;
    EXPECT_EQ(
        ErrorCode::OK,
        backend_.Get(BuildBatchRecordKey(kCluster, 2, kSourceA), ignored));
    EXPECT_EQ(
        ErrorCode::OK,
        backend_.Get(BuildBatchRecordKey(kCluster, 1, kSourceB), ignored));
}

TEST_F(StreamCompactorTest, MemoryBudgetSkipsPublicationAndAllowsRetry) {
    AppendBatch(kSourceA, {MakeRemoveEntry("key")});
    BatchOpLogStreamCompactorResourceOptions resources;
    resources.max_temporary_memory_bytes = 1;
    BatchOpLogStreamCompactor compactor(
        backend_, *fault_store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, resources);

    EXPECT_EQ(ErrorCode::BUFFER_OVERFLOW, compactor.RunOnce());
    std::string latest;
    EXPECT_EQ(
        ErrorCode::ETCD_KEY_NOT_EXIST,
        backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceA),
                     latest));

    auto retry = MakeCompactor(kSourceA);
    EXPECT_EQ(ErrorCode::OK, retry->RunOnce());
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest));
}

TEST_F(StreamCompactorTest, StopInterruptsRestoreThrottle) {
    AppendBatch(kSourceA, {MakeRemoveEntry("key")});
    BatchOpLogStreamCompactorResourceOptions resources;
    resources.max_restore_entries_per_second = 1;
    BatchOpLogStreamCompactor compactor(
        backend_, *fault_store_, kCluster, kSourceA,
        /*snapshot_interval_seconds=*/60, /*chunk_object_count=*/2,
        LeaseFactoryFor(kSourceA, 100), {}, resources);
    ErrorCode result = ErrorCode::OK;
    std::thread worker([&] { result = compactor.RunOnce(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const auto stopped_at = std::chrono::steady_clock::now();
    compactor.Stop();
    worker.join();
    EXPECT_LT(std::chrono::steady_clock::now() - stopped_at,
              std::chrono::milliseconds(900));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, result);
}

TEST_F(StreamCompactorTest, UnknownCommitOutcomeRetainsPublishedSnapshot) {
    AppendBatch(kSourceA, {MakeRemoveEntry("key")});
    auto compactor = MakeCompactor(kSourceA);
    backend_.LoseNextTxnResponseAfterCommit();

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, compactor->RunOnce());
    std::string latest;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest));
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(latest);
    ASSERT_TRUE(descriptor.has_value());
    std::string manifest;
    ASSERT_TRUE(
        fault_store_->DownloadString(descriptor->manifest_key, manifest));
    EXPECT_FALSE(manifest.empty());
}

TEST_F(StreamCompactorTest, EquivalenceAtMultiplePositionsAndStages) {
    // Stage 1: 4 batches ending at batch 4.
    AppendBatch(kSourceA, {MakeSegmentMountEntry("seg-ep-1", 16384),
                           MakeSegmentMountEntry("seg-ep-2", 8192)});
    AppendBatch(kSourceA, {MakePutEntry("k1", 1024, 11, "seg-ep-1"),
                           MakePutEntry("shared", 2048, 12, "seg-ep-1"),
                           MakeVSegmentEntry("part-1", 1)});
    AppendBatch(kSourceA, {MakePutEntry("k2", 1025, 13, "seg-ep-2"),
                           MakeObjectStoragePrepare("ext-obj", 9001),
                           MakeVSegmentEntry("part-2", 1)});
    AppendBatch(kSourceA,
                {MakePutEntry("shared", 4096, 14, "seg-ep-2"),
                 MakeRemoveEntry("k1"), MakeVSegmentEntry("part-1", 2)});

    const std::string stream_root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string global_gc_prefix =
        ha::BuildBatchOpLogSnapshotRoot(kCluster) + "/batch-oplog/";
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    VerifySnapshotBaselineEquivalent(kSourceA);  // snapshot at batch 4

    // Stage 2: append batches 5..7 after first snapshot and verify recovery.
    AppendBatch(kSourceA, {MakeObjectStorageCommit("ext-obj", 9001),
                           MakeSegmentMountEntry("seg-ep-3", 4096),
                           MakeVSegmentEntry("part-1", 3)});
    AppendBatch(kSourceA, {MakeSegmentUnmountEntry("seg-ep-2"),
                           MakePutEntry("k3", 512, 15, "seg-ep-3"),
                           MakeVSegmentEntry("part-2", 2)});
    AppendBatch(kSourceA, {MakeRemoveEntry("shared"),
                           MakePutEntry("k4", 700, 16, "seg-ep-1")});

    ASSERT_EQ(ErrorCode::OK,
              compactor->RunOnce());  // second snapshot at batch 7
    std::string latest_second, fallback_second;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest_second));
    ASSERT_EQ(
        ErrorCode::OK,
        backend_.Get(ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, kSourceA),
                     fallback_second));
    auto latest_desc = ha::DecodeBatchOpLogSnapshotDescriptor(latest_second);
    auto fallback_desc =
        ha::DecodeBatchOpLogSnapshotDescriptor(fallback_second);
    ASSERT_TRUE(latest_desc.has_value());
    ASSERT_TRUE(fallback_desc.has_value());
    EXPECT_EQ(7u, latest_desc->last_included_batch_id);
    EXPECT_EQ(4u, fallback_desc->last_included_batch_id);

    // With suffix after snapshot 2, recovery must read latest snapshot chunks
    // under the per-stream root (not global root, not pure full replay).
    fault_store_->ClearChunkDownloadKeys();
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    bool present_mid = false;
    auto mid_recovered =
        RecoverViaService(*snapshot_svc, kSourceA, &present_mid);
    ASSERT_TRUE(mid_recovered.has_value());
    EXPECT_TRUE(present_mid);
    ExpectSameStreamState(ReplayFromScratch(backend_, kSourceA),
                          *mid_recovered);
    {
        const std::string expected_chunk_prefix =
            ha::BuildBatchOpLogSnapshotArtifactPrefix(
                stream_root, latest_desc->snapshot_id) +
            "objects/";
        const auto keys = fault_store_->chunk_download_keys();
        ASSERT_FALSE(keys.empty());
        for (const auto& k : keys) {
            EXPECT_TRUE(k.starts_with(expected_chunk_prefix)) << k;
            EXPECT_FALSE(k.starts_with(global_gc_prefix)) << k;
        }
    }

    // Stage 3: append batches 8..10 after second snapshot.
    AppendBatch(kSourceA, {MakePutEntry("k2", 8888, 17, "seg-ep-3"),
                           MakeVSegmentEntry("part-1", 4)});
    AppendBatch(kSourceA, {MakeRemoveEntry("k3"),
                           MakeObjectStoragePrepare("ext-obj-2", 9002)});
    AppendBatch(kSourceA, {MakePutEntry("k5", 123, 18, "seg-ep-1"),
                           MakeSegmentMountEntry("seg-ep-2", 32768)});
    // Third run restores previous snapshot into temp storage and snapshots on.
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    VerifySnapshotBaselineEquivalent(kSourceA);  // snapshot at batch 10

    const FullState expected = ReplayFromScratch(backend_, kSourceA);
    EXPECT_FALSE(expected.object_storage.records.empty());
    EXPECT_TRUE(expected.object_storage.target.has_value());

    fault_store_->ClearChunkDownloadKeys();
    auto replay_svc = MakeService(false, backend_, nullptr);
    bool present = false;
    auto from_snapshot = RecoverViaService(*snapshot_svc, kSourceA, &present);
    ASSERT_TRUE(from_snapshot.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(expected, *from_snapshot);
    EXPECT_FALSE(fault_store_->chunk_download_keys().empty());
    for (const auto& k : fault_store_->chunk_download_keys()) {
        EXPECT_TRUE(k.starts_with(stream_root + "/batch-oplog/")) << k;
    }

    bool legacy_present = false;
    auto from_legacy =
        RecoverViaService(*replay_svc, kSourceA, &legacy_present);
    ASSERT_TRUE(from_legacy.has_value());
    EXPECT_TRUE(legacy_present);
    ExpectSameStreamState(*from_legacy, *from_snapshot);

    // Also verify direct provider baseline aux sections field by field.
    VerifySnapshotBaselineEquivalent(kSourceA);

    // Nothing global was written, stream objects exist in per-stream root,
    // no batch deleted, no floor written.
    std::vector<std::string> global_objects, stream_objects;
    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(global_gc_prefix, global_objects));
    EXPECT_TRUE(global_objects.empty());
    ASSERT_TRUE(store_->ListObjectsWithPrefix(stream_root + "/batch-oplog/",
                                              stream_objects));
    EXPECT_FALSE(stream_objects.empty());
    EXPECT_EQ(0u, backend_.delete_range_calls());
    EXPECT_EQ(10u, backend_.BatchCount(kSourceA));
    std::string floor_value;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor_value));
}

TEST_F(StreamCompactorTest, TwoStreamsSnapshotsLeasesAndFloorsAreIsolated) {
    for (int i = 0; i < 5; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("a-key-" + std::to_string(i),
                                            100 + i, 1000 + i, "seg-a")});
    }
    for (int i = 0; i < 3; ++i) {
        AppendBatch(kSourceB, {MakePutEntry("b-key-" + std::to_string(i),
                                            200 + i, 2000 + i, "seg-b")});
    }

    SnapshotMaintenanceLease lease_a(kCluster, kSourceA);
    SnapshotMaintenanceLease lease_b(kCluster, kSourceB);
    EXPECT_NE(lease_a.lock_key(), lease_b.lock_key());
    EXPECT_EQ(lease_a.lock_key(),
              ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, kSourceA));

    auto compactor_a = MakeCompactor(kSourceA);
    auto compactor_b = MakeCompactor(kSourceB);
    ASSERT_EQ(ErrorCode::OK, compactor_a->RunOnce());

    std::string a_latest;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          a_latest));
    std::string ignored;
    EXPECT_EQ(
        ErrorCode::ETCD_KEY_NOT_EXIST,
        backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceB),
                     ignored));

    // Advance A only, then snapshot B and confirm A's pointer is untouched.
    AppendBatch(kSourceA, {MakePutEntry("a-extra", 55, 1055, "seg-a")});
    ASSERT_EQ(ErrorCode::OK, compactor_a->RunOnce());
    ASSERT_EQ(ErrorCode::OK, compactor_b->RunOnce());

    std::string a_latest_after, b_latest;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          a_latest_after));
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceB),
                                          b_latest));
    EXPECT_NE(a_latest_after, a_latest);  // A advanced to batch 6
    auto b_desc = ha::DecodeBatchOpLogSnapshotDescriptor(b_latest);
    auto a_desc = ha::DecodeBatchOpLogSnapshotDescriptor(a_latest_after);
    ASSERT_TRUE(b_desc.has_value());
    ASSERT_TRUE(a_desc.has_value());
    EXPECT_EQ(6u, a_desc->last_included_batch_id);
    EXPECT_EQ(3u, b_desc->last_included_batch_id);

    // Reference replays computed BEFORE floor is set so reference reader is
    // not blocked by floor > cursor (REBOOTSTRAP_REQUIRED).
    const FullState expected_a = ReplayFromScratch(backend_, kSourceA);
    const FullState expected_b = ReplayFromScratch(backend_, kSourceB);

    // A's compaction floor does not leak to B or to the global namespace.
    ASSERT_EQ(ErrorCode::OK,
              backend_.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           "2"));
    uint64_t floor = 0;
    ASSERT_EQ(ErrorCode::OK, OpLogBatchStorage(kCluster, backend_, kSourceA)
                                 .ReadCompactionFloor(floor));
    EXPECT_EQ(2u, floor);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              OpLogBatchStorage(kCluster, backend_, kSourceB)
                  .ReadCompactionFloor(floor));
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              OpLogBatchStorage(kCluster, backend_).ReadCompactionFloor(floor));

    const std::string root_a =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string root_b =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceB);
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    bool present = false;

    // Snapshot at batch 6 satisfies floor=2 -> A recovers from snapshot
    // baseline (batch 6), not from batch 1 and not from B's stream.
    fault_store_->ClearChunkDownloadKeys();
    auto state_a = RecoverViaService(*snapshot_svc, kSourceA, &present);
    ASSERT_TRUE(state_a.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(expected_a, *state_a);
    {
        const std::string a_chunk_prefix =
            ha::BuildBatchOpLogSnapshotArtifactPrefix(root_a,
                                                      a_desc->snapshot_id) +
            "objects/";
        const auto keys = fault_store_->chunk_download_keys();
        ASSERT_FALSE(keys.empty());
        for (const auto& k : keys) {
            EXPECT_TRUE(k.starts_with(a_chunk_prefix)) << k;
        }
    }

    fault_store_->ClearChunkDownloadKeys();
    auto state_b = RecoverViaService(*snapshot_svc, kSourceB, &present);
    ASSERT_TRUE(state_b.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(expected_b, *state_b);
    {
        const std::string b_chunk_prefix =
            ha::BuildBatchOpLogSnapshotArtifactPrefix(root_b,
                                                      b_desc->snapshot_id) +
            "objects/";
        const auto keys = fault_store_->chunk_download_keys();
        ASSERT_FALSE(keys.empty());
        for (const auto& k : keys) {
            EXPECT_TRUE(k.starts_with(b_chunk_prefix)) << k;
        }
    }
    EXPECT_EQ(0u, backend_.delete_range_calls());

    // Run the real legacy global GC against a valid global snapshot; stream
    // roots must sit outside its actual scan prefix and survive untouched.
    const std::string global_root = ha::BuildBatchOpLogSnapshotRoot(kCluster);
    BatchOpLogSnapshotMaterializedData global_seed;
    global_seed.last_included_seq = 0;
    global_seed.last_included_batch_id = 0;
    global_seed.producer_view_version = 0;
    auto global_desc_json = BatchOpLogSnapshotWriter(*store_).WriteMaterialized(
        global_seed, global_root, "0-901", 2, 12345,
        [](size_t, std::vector<StandbyObjectEntry>&) { return false; },
        [] { return true; });
    ASSERT_TRUE(global_desc_json.has_value()) << global_desc_json.error();

    const std::string global_lock =
        ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster);
    ASSERT_EQ(ErrorCode::OK, backend_.Put(global_lock, "901"));
    auto g_pub_lease = SnapshotMaintenanceLease::MakeForTesting(
        kCluster, "901", backend_.CreateRevision(global_lock));
    ASSERT_EQ(ErrorCode::OK, BatchOpLogSnapshotPublisher(backend_, kCluster)
                                 .Publish(*g_pub_lease, *global_desc_json));

    std::vector<std::string> global_batch_objects;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(global_root + "/batch-oplog/",
                                              global_batch_objects));
    ASSERT_FALSE(global_batch_objects.empty());
    const std::string global_snap_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(global_root, "0-901");
    for (const auto& k : global_batch_objects) {
        EXPECT_TRUE(k.starts_with(global_snap_prefix)) << k;
    }

    std::vector<std::string> a_objs_before, a_objs_after;
    std::vector<std::string> b_objs_before, b_objs_after;
    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(root_a + "/batch-oplog/", a_objs_before));
    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(root_b + "/batch-oplog/", b_objs_before));
    ASSERT_FALSE(a_objs_before.empty());
    ASSERT_FALSE(b_objs_before.empty());

    auto gc_lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, "901");
    BatchOpLogSnapshotGc gc(backend_, *store_, kCluster, global_root);
    ASSERT_EQ(ErrorCode::OK,
              gc.Run(*gc_lease, *global_desc_json, std::nullopt));

    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(root_a + "/batch-oplog/", a_objs_after));
    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(root_b + "/batch-oplog/", b_objs_after));
    std::sort(a_objs_before.begin(), a_objs_before.end());
    std::sort(a_objs_after.begin(), a_objs_after.end());
    std::sort(b_objs_before.begin(), b_objs_before.end());
    std::sort(b_objs_after.begin(), b_objs_after.end());
    EXPECT_EQ(a_objs_before, a_objs_after);
    EXPECT_EQ(b_objs_before, b_objs_after);
}

TEST_F(StreamCompactorTest, CorruptLatestFallsBackToFallback) {
    for (int i = 0; i < 3; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("key-a", 100 + i, 10 + i, "seg-1"),
                               MakeVSegmentEntry("part-a", i + 1)});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());  // latest=3

    AppendBatch(kSourceA, {MakePutEntry("key-b", 200, 20, "seg-1"),
                           MakeVSegmentEntry("part-a", 4)});
    AppendBatch(kSourceA, {MakePutEntry("key-c", 300, 30, "seg-1")});
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());  // latest=5, fallback=3

    std::string latest_pointer, fallback_pointer;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest_pointer));
    ASSERT_EQ(
        ErrorCode::OK,
        backend_.Get(ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, kSourceA),
                     fallback_pointer));
    auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(latest_pointer);
    auto fallback_desc =
        ha::DecodeBatchOpLogSnapshotDescriptor(fallback_pointer);
    ASSERT_TRUE(descriptor.has_value());
    ASSERT_TRUE(fallback_desc.has_value());
    ASSERT_NE(descriptor->snapshot_id, fallback_desc->snapshot_id);
    ASSERT_TRUE(store_->UploadString(descriptor->manifest_key, "corrupted"));
    std::string corrupted_check;
    ASSERT_TRUE(
        store_->DownloadString(descriptor->manifest_key, corrupted_check));
    EXPECT_EQ("corrupted", corrupted_check);

    // Latest fails manifest verification before chunks; recovery must start
    // from fallback snapshot 3's chunks and replay suffix 4..5 (not full
    // replay).
    fault_store_->ClearChunkDownloadKeys();
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    bool present = false;
    auto recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_TRUE(present);
    const auto expected = ReplayFromScratch(backend_, kSourceA);
    ExpectSameStreamState(expected, *recovered);

    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string fallback_chunk_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(root,
                                                  fallback_desc->snapshot_id) +
        "objects/";
    const auto keys = fault_store_->chunk_download_keys();
    ASSERT_FALSE(keys.empty());
    for (const auto& k : keys) {
        EXPECT_TRUE(k.starts_with(fallback_chunk_prefix)) << k;
    }

    fault_store_->ClearChunkDownloadKeys();
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_, root,
                                        kSourceA);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    auto base_res = provider.RestoreBaseline(meta, reg);
    ASSERT_TRUE(base_res.has_value());
    EXPECT_TRUE(base_res->from_snapshot);
    EXPECT_EQ(fallback_desc->last_included_batch_id,
              base_res->last_included_batch_id);
    ExpectSameWeights(expected.weights, meta.SnapshotWeightMetadata());
    ExpectSameObjectStorage(expected.object_storage,
                            meta.SnapshotObjectReplicas());
}

TEST_F(StreamCompactorTest, TransientErrorsReturnRetryableNotEmptyState) {
    for (int i = 0; i < 3; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("key-" + std::to_string(i), 100 + i,
                                            10 + i, "seg-1")});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    AppendBatch(kSourceA, {MakePutEntry("key-suffix", 999, 50, "seg-1")});

    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    auto clock = std::make_shared<FakeClock>();
    AttachFakeClock(*snapshot_svc, clock);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_, root,
                                        kSourceA);
    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceA);
    const std::string prefix_key = BuildDurablePrefixKey(kCluster, kSourceA);

    // Snapshot store read failure must fail RestoreBaseline (no silent full
    // replay masking) and must actually hit the object store inspect fault.
    fault_store_->SetFailReads(true);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    const size_t inspect_before = fault_store_->inspect_calls();
    auto baseline = provider.RestoreBaseline(meta, reg);
    EXPECT_GT(fault_store_->inspect_calls(), inspect_before);
    ASSERT_FALSE(baseline.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, baseline.error());

    const auto real_start = std::chrono::steady_clock::now();
    bool present = true;
    const size_t svc_inspect_before = fault_store_->inspect_calls();
    auto recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    EXPECT_GT(fault_store_->inspect_calls(), svc_inspect_before);
    ASSERT_FALSE(recovered.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, recovered.error());
    EXPECT_FALSE(present);
    EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - real_start)
                  .count(),
              5000);
    fault_store_->SetFailReads(false);

    // Persistent latest-key read failure: fails before any chunk progress, so
    // bounded by the no-new-progress failed-attempt budget.
    {
        clock->now_ms.store(0);
        clock->sleep_calls.store(0);
        backend_.SetGetError(latest_key, ErrorCode::ETCD_OPERATION_ERROR);
        const size_t attempts_before = backend_.GetAttempts(latest_key);
        recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
        ASSERT_FALSE(recovered.has_value());
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, recovered.error());
        const size_t attempts =
            backend_.GetAttempts(latest_key) - attempts_before;
        EXPECT_GT(attempts, 2u);
        EXPECT_LE(attempts, 10u);
        EXPECT_GT(clock->sleep_calls.load(), 0);
        backend_.SetGetError(latest_key, ErrorCode::OK);
    }

    // Persistent durable_prefix read failure: pre-provider steps use the 30s
    // no-progress time budget with backoff.
    {
        clock->now_ms.store(0);
        clock->sleep_calls.store(0);
        backend_.SetGetError(prefix_key, ErrorCode::ETCD_OPERATION_ERROR);
        const size_t attempts_before = backend_.GetAttempts(prefix_key);
        recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
        ASSERT_FALSE(recovered.has_value());
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, recovered.error());
        EXPECT_GT(backend_.GetAttempts(prefix_key) - attempts_before, 5u);
        EXPECT_GT(clock->sleep_calls.load(), 5);
        EXPECT_GT(clock->now_ms.load(), 30000);
        backend_.SetGetError(prefix_key, ErrorCode::OK);
    }

    // Once transient faults clear, recovery succeeds from the snapshot.
    fault_store_->ClearChunkDownloadKeys();
    recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_TRUE(present);
    const auto expected = ReplayFromScratch(backend_, kSourceA);
    ExpectSameStreamState(expected, *recovered);
    EXPECT_FALSE(fault_store_->chunk_download_keys().empty());
    EXPECT_EQ(4u, backend_.BatchCount(kSourceA));
}

TEST_F(StreamCompactorTest, TransientErrorsRecoverWithinOneCallWithBackoff) {
    for (int i = 0; i < 4; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("key-" + std::to_string(i), 100 + i,
                                            10 + i, "seg-1")});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());  // snapshot at batch 4
    AppendBatch(kSourceA, {MakePutEntry("key-suffix", 999, 50, "seg-1")});

    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    auto clock = std::make_shared<FakeClock>();
    AttachFakeClock(*snapshot_svc, clock);
    const auto expected = ReplayFromScratch(backend_, kSourceA);
    const std::string prefix_key = BuildDurablePrefixKey(kCluster, kSourceA);
    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceA);
    const std::string floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster, kSourceA);

    struct GetCase {
        std::string key;
        int failures;
    };
    for (const auto& tc : {GetCase{prefix_key, 6}, GetCase{latest_key, 5},
                           GetCase{floor_key, 4}}) {
        SCOPED_TRACE(tc.key);
        clock->now_ms.store(0);
        clock->sleep_calls.store(0);
        backend_.SetGetTransientFailures(tc.key, tc.failures);
        bool present = false;
        auto recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
        ASSERT_TRUE(recovered.has_value());
        EXPECT_TRUE(present);
        ExpectSameStreamState(expected, *recovered);
        EXPECT_GE(clock->sleep_calls.load(), tc.failures);
        backend_.SetGetTransientFailures(tc.key, 0);
    }

    // Transient object-store inspect failures during snapshot restore retry
    // inside the same call and provably hit the snapshot store fault point.
    clock->now_ms.store(0);
    clock->sleep_calls.store(0);
    const size_t inspect_before = fault_store_->inspect_calls();
    fault_store_->SetReadFailureCount(4);
    bool present = false;
    auto store_recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    EXPECT_GT(fault_store_->inspect_calls(), inspect_before + 4u);
    ASSERT_TRUE(store_recovered.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(expected, *store_recovered);
    EXPECT_GT(clock->sleep_calls.load(), 0);

    // In-place ReplaySuffix retry: batch Range fails 3 times during suffix
    // catch-up; a single RestoreBaseline (hooks enabled) still succeeds from
    // the snapshot baseline without discarding progress.
    clock->now_ms.store(0);
    backend_.SetBatchRangeTransientFailures(3);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_, root,
                                        kSourceA);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    BatchOpLogSnapshotRestoreHooks hooks;
    int progress_events = 0;
    hooks.on_progress = [&](const std::string&, uint64_t) {
        ++progress_events;
    };
    hooks.retry_sleep = [&clock](std::chrono::milliseconds d) {
        clock->Sleep(d);
    };
    auto restored = provider.RestoreBaseline(meta, reg, nullptr, 0, {}, hooks);
    ASSERT_TRUE(restored.has_value());
    EXPECT_TRUE(restored->from_snapshot);
    EXPECT_GT(progress_events, 0);
}

TEST_F(StreamCompactorTest,
       LongRecoveryWithContinuousProgressExceeds30sStillSucceeds) {
    // Part A: no snapshot -> provider full replay across multiple pages. One
    // batch-target Get per poll advances fake clock by 20s (pages of 1024).
    constexpr int kBatches = 1100;  // exceeds PollOnce default page of 1024
    for (int i = 1; i <= kBatches; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 100 + i,
                                            i, "seg-1")});
    }
    auto clock_a = std::make_shared<FakeClock>();
    auto full_replay_svc = MakeService(true, backend_, fault_store_.get());
    AttachFakeClock(*full_replay_svc, clock_a);
    backend_.SetBatchGetClockAdvance(&clock_a->now_ms, 20000);
    const size_t chunk_attempts_before =
        fault_store_->chunk_download_attempts();
    bool present_a = false;
    auto recovered_a =
        RecoverViaService(*full_replay_svc, kSourceA, &present_a);
    backend_.SetBatchGetClockAdvance(nullptr, 0);
    ASSERT_TRUE(recovered_a.has_value());
    EXPECT_TRUE(present_a);
    EXPECT_EQ(static_cast<size_t>(kBatches), recovered_a->objects.size());
    EXPECT_GE(clock_a->now_ms.load(), 40000);   // total fake time > 30s
    EXPECT_EQ(0, clock_a->sleep_calls.load());  // healthy progress: no backoff
    // Full replay from OpLog batches must not have read snapshot chunks.
    EXPECT_EQ(chunk_attempts_before, fault_store_->chunk_download_attempts());

    // Part B: snapshot restore whose object chunks download slowly (>30s total)
    // still succeeds because each restored chunk reports progress.
    for (int i = 0; i < 10; ++i) {
        AppendBatch(kSourceB, {MakePutEntry("b-obj-" + std::to_string(i),
                                            50 + i, 2000 + i, "seg-b")});
    }
    BatchOpLogStreamCompactor compactor_b(
        backend_, *store_, kCluster, kSourceB, /*snapshot_interval_seconds=*/60,
        /*chunk_object_count=*/2, LeaseFactoryFor(kSourceB, 700));
    ASSERT_EQ(ErrorCode::OK, compactor_b.RunOnce());  // 5 chunks of 2 objects

    auto clock_b = std::make_shared<FakeClock>();
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    AttachFakeClock(*snapshot_svc, clock_b);
    fault_store_->SetDownloadClockAdvance(&clock_b->now_ms,
                                          10000);  // 5*10s=50s
    const size_t b_chunks_before = fault_store_->chunk_download_attempts();
    bool present_b = false;
    auto recovered_b = RecoverViaService(*snapshot_svc, kSourceB, &present_b);
    fault_store_->SetDownloadClockAdvance(nullptr, 0);
    ASSERT_TRUE(recovered_b.has_value());
    EXPECT_TRUE(present_b);
    EXPECT_EQ(10u, recovered_b->objects.size());
    ExpectSameStreamState(ReplayFromScratch(backend_, kSourceB), *recovered_b);
    EXPECT_GE(fault_store_->chunk_download_attempts() - b_chunks_before, 5u);
    EXPECT_GT(clock_b->now_ms.load(), 30000);
    EXPECT_EQ(0, clock_b->sleep_calls.load());
}

OpLogEntry MakeZeroReplicaIdPutEntry(const std::string& key) {
    MetadataPayload payload;
    payload.client_id = {1, 2};
    payload.size = 4096;
    Replica::Descriptor replica;
    replica.id = 0;  // rejected by provider ValidateReplicaIds / chunk checks
    replica.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor mem_desc;
    mem_desc.buffer_descriptor.transport_endpoint_ = "seg-1";
    mem_desc.buffer_descriptor.buffer_address_ = 0x2000;
    mem_desc.buffer_descriptor.size_ = 4096;
    replica.descriptor_variant = mem_desc;
    payload.replicas = {replica};
    return MakeEntry(OpType::PUT_END, key,
                     struct_pack::serialize<std::string>(payload));
}

TEST_F(StreamCompactorTest, NonTransientFailureFallsBackOnlyWithoutFloor) {
    AppendBatch(kSourceA, {MakePutEntry("good-key", 100, 11, "seg-1")});
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK,
              compactor->RunOnce());  // valid snapshot at batch 1

    // Provider's snapshot and full-replay baselines both run ValidateReplicaIds
    // and reject replica id=0; the original poll loop accepts/applies it per
    // legacy rules and returns OK.
    AppendBatch(kSourceA, {MakeZeroReplicaIdPutEntry("zero-replica-key")});

    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    auto legacy_svc = MakeService(false, backend_, nullptr);

    bool present_snap = false;
    auto from_snapshot =
        RecoverViaService(*snapshot_svc, kSourceA, &present_snap);
    ASSERT_TRUE(from_snapshot.has_value());
    EXPECT_TRUE(present_snap);
    bool present_legacy = false;
    auto from_legacy =
        RecoverViaService(*legacy_svc, kSourceA, &present_legacy);
    ASSERT_TRUE(from_legacy.has_value());
    ExpectSameStreamState(*from_legacy, *from_snapshot);

    // With a compaction floor present, falling back is forbidden: return an
    // error (retryable INCOMPLETE so ring adoption never finalizes empty) and
    // empty outputs even if callers passed non-empty buffers.
    const std::string floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster, kSourceA);
    ASSERT_EQ(ErrorCode::OK, backend_.Put(floor_key, "1"));
    bool present = true;
    std::vector<StandbyObjectEntry> objects(
        1, StandbyObjectEntry{"default", "stale", StandbyObjectMetadata{}});
    std::vector<StandbySegmentInfo> segments(1, StandbySegmentInfo{});
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments(
        1, vsegment::PartitionVSegmentSnapshot{});
    const ErrorCode err = snapshot_svc->RecoverStateFromOpLogStream(
        kSourceA, present, objects, segments, vsegments);
    EXPECT_NE(ErrorCode::OK, err);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, err);
    EXPECT_FALSE(present);
    EXPECT_TRUE(objects.empty());
    EXPECT_TRUE(segments.empty());
    EXPECT_TRUE(vsegments.empty());
}

TEST_F(StreamCompactorTest, SkipsWithoutNewBatchAndStopsBackgroundPromptly) {
    AppendBatch(kSourceA, {MakePutEntry("k1", 100, 11, "seg-1")});
    AppendBatch(kSourceA, {MakePutEntry("k2", 200, 12, "seg-1")});

    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    std::string latest_first;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest_first));
    const size_t uploads_after_first = fault_store_->upload_calls();

    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    std::string latest_second;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest_second));
    EXPECT_EQ(latest_first, latest_second);
    EXPECT_EQ(uploads_after_first, fault_store_->upload_calls());

    compactor->Start();
    EXPECT_TRUE(compactor->IsRunning());
    const auto t0 = std::chrono::steady_clock::now();
    compactor->Stop();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0);
    EXPECT_LT(elapsed.count(), 2000);
    EXPECT_FALSE(compactor->IsRunning());
}

TEST_F(StreamCompactorTest, WeightMetadataSurvivesIncrementalSnapshots) {
    AppendBatch(kSourceA, {MakeSegmentMountEntry("seg-1", 8192)});
    AppendBatch(kSourceA, {MakePutEntry("k1", 100, 11, "seg-1")});
    const auto at_batch2 = ReplayFromScratch(backend_, kSourceA);

    // Seed snapshot at batch 2 with weight metadata and a self-consistent
    // object set for batch 2's cursor, using the shared materialized writer.
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    BatchOpLogSnapshotMaterializedData seed;
    seed.last_included_seq = 2;
    seed.last_included_batch_id = 2;
    seed.producer_view_version = 0;
    seed.segments = at_batch2.segments;
    seed.weight_metadata = MakeSampleWeightSnapshot();
    size_t offset = 0;
    const std::vector<StandbyObjectEntry> seed_objects = at_batch2.objects;
    BatchOpLogSnapshotWriter writer(*store_);
    auto descriptor_json = writer.WriteMaterialized(
        seed, root, "2-501", 2, 12345,
        [&offset, &seed_objects](size_t count,
                                 std::vector<StandbyObjectEntry>& out) {
            out.clear();
            while (out.size() < count && offset < seed_objects.size()) {
                out.push_back(seed_objects[offset++]);
            }
            return !out.empty();
        },
        [&offset, &seed_objects] { return offset >= seed_objects.size(); });
    ASSERT_TRUE(descriptor_json.has_value()) << descriptor_json.error();

    const std::string lock_key =
        ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, kSourceA);
    ASSERT_EQ(ErrorCode::OK, backend_.Put(lock_key, "501"));
    const auto create_rev = backend_.CreateRevision(lock_key);
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, "501",
                                                          create_rev, kSourceA);
    BatchOpLogSnapshotPublisher publisher(backend_, kCluster, kSourceA);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, *descriptor_json));

    AppendBatch(kSourceA, {MakePutEntry("k2", 200, 12, "seg-1")});
    AppendBatch(kSourceA, {MakePutEntry("k3", 300, 13, "seg-1")});

    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());  // batch 4 > 2 -> publishes

    BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_, root,
                                        kSourceA);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    auto baseline = provider.RestoreBaseline(meta, reg);
    ASSERT_TRUE(baseline.has_value());
    EXPECT_TRUE(baseline->from_snapshot);
    ExpectSameWeights(MakeSampleWeightSnapshot(),
                      meta.SnapshotWeightMetadata());
    EXPECT_EQ(4u, baseline->last_included_batch_id);
    EXPECT_EQ(4u, baseline->last_applied_batch_id);
    const auto full_expected = ReplayFromScratch(backend_, kSourceA);
    FullState actual_from_baseline;
    meta.Snapshot(actual_from_baseline.objects);
    actual_from_baseline.segments = reg.GetAllSegments();
    actual_from_baseline.vsegments = baseline->vsegment_partitions;
    ExpectSameStreamState(full_expected, actual_from_baseline);
    EXPECT_EQ(0u, backend_.delete_range_calls());
}

TEST_F(StreamCompactorTest, CompactorLifecycleFollowsSwitchAndPerMasterMode) {
    class ScopedLocalPath {
       public:
        explicit ScopedLocalPath(const std::string& path) : path_(path) {
            if (const char* prev =
                    std::getenv("MOONCAKE_SNAPSHOT_LOCAL_PATH")) {
                previous_ = prev;
            }
            ::setenv("MOONCAKE_SNAPSHOT_LOCAL_PATH", path_.c_str(), 1);
        }
        ~ScopedLocalPath() {
            if (previous_) {
                ::setenv("MOONCAKE_SNAPSHOT_LOCAL_PATH", previous_->c_str(), 1);
            } else {
                ::unsetenv("MOONCAKE_SNAPSHOT_LOCAL_PATH");
            }
        }

       private:
        std::string path_;
        std::optional<std::string> previous_;
    } scoped_path(root_ + "/lifecycle_store");

    AppendBatch(kSourceA, {MakePutEntry("k1", 100, 11, "seg-1")});

    // Flag off: ActivateServing must not create the stream compactor.
    {
        auto off_cfg = MasterServiceConfig::builder()
                           .set_enable_ha(true)
                           .set_enable_oplog(true)
                           .set_cluster_id(kCluster)
                           .build();
        off_cfg.ha_backend_type = "etcd";
        off_cfg.ha_backend_connstring.clear();
        off_cfg.master_id = kSourceA;
        off_cfg.enable_oplog_snapshot = false;
        MasterService service(off_cfg);
        ASSERT_EQ(
            ErrorCode::OK,
            MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                std::shared_ptr<HaKvBackend>(&backend_, [](HaKvBackend*) {})));
        MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
            service, MasterService::RestoreLifecycleState::kReady);
        service.ActivateServing();
        EXPECT_FALSE(MasterServiceTestPeer(service)
                         .HasStreamSnapshotCompactorForTesting());
    }

    // Flag on with per-master streams: starts on ActivateServing and stops on
    // StopBatchOpLogWriter (called on supervisor serve teardown).
    {
        auto on_cfg = MasterServiceConfig::builder()
                          .set_enable_ha(true)
                          .set_enable_oplog(true)
                          .set_cluster_id(kCluster)
                          .build();
        on_cfg.ha_backend_type = "etcd";
        on_cfg.ha_backend_connstring.clear();
        on_cfg.master_id = kSourceA;
        on_cfg.enable_oplog_snapshot = true;
        on_cfg.snapshot_object_store_type = "local";
        on_cfg.snapshot_chunk_object_count = 2;
        on_cfg.snapshot_interval_seconds = 60;
        MasterService service(on_cfg);
        ASSERT_EQ(
            ErrorCode::OK,
            MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                std::shared_ptr<HaKvBackend>(&backend_, [](HaKvBackend*) {})));
        EXPECT_FALSE(MasterServiceTestPeer(service)
                         .HasStreamSnapshotCompactorForTesting());
        MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
            service, MasterService::RestoreLifecycleState::kReady);
        service.ActivateServing();
        EXPECT_TRUE(MasterServiceTestPeer(service)
                        .HasStreamSnapshotCompactorForTesting());
        service.StopBatchOpLogWriter();
        EXPECT_FALSE(MasterServiceTestPeer(service)
                         .HasStreamSnapshotCompactorForTesting());
    }
}

TEST_F(StreamCompactorTest, LaterChunkFailureBoundedByNoNewProgressBudget) {
    for (int i = 0; i < 6; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 100 + i,
                                            100 + i, "seg-1")});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());

    // First 2 chunks succeed; chunk 2 keeps failing transiently. Each chunk
    // download advances fake clock by 15s (45s per attempt > 30s stall limit).
    fault_store_->SetDownloadFailure("/objects/2.bin", -1);
    auto clock = std::make_shared<FakeClock>();
    fault_store_->SetDownloadClockAdvance(&clock->now_ms, 15000);

    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    AttachFakeClock(*snapshot_svc, clock);
    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceA);
    const size_t attempts_before = backend_.GetAttempts(latest_key);
    const size_t chunk_dl_before = fault_store_->chunk_download_attempts();
    const size_t chunk_fail_before = fault_store_->chunk_download_failures();
    fault_store_->ClearChunkDownloadKeys();
    const auto real_start = std::chrono::steady_clock::now();

    bool present = false;
    std::vector<StandbyObjectEntry> objects(1);
    std::vector<StandbySegmentInfo> segments(1);
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments(1);
    const ErrorCode err = snapshot_svc->RecoverStateFromOpLogStream(
        kSourceA, present, objects, segments, vsegments);

    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, err);
    EXPECT_FALSE(present);
    EXPECT_TRUE(objects.empty());
    EXPECT_TRUE(segments.empty());
    EXPECT_TRUE(vsegments.empty());
    const size_t attempts = backend_.GetAttempts(latest_key) - attempts_before;
    EXPECT_LE(attempts, 12u);
    EXPECT_GE(attempts, 3u);
    // Fault point really hit on every attempt (no silent full replay), and
    // prefix chunks 0,1 were downloaded on every attempt before failing on 2.
    EXPECT_EQ(attempts,
              fault_store_->chunk_download_failures() - chunk_fail_before);
    EXPECT_GE(fault_store_->chunk_download_attempts() - chunk_dl_before,
              3u * attempts);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const auto keys = fault_store_->chunk_download_keys();
    ASSERT_FALSE(keys.empty());
    for (const auto& k : keys) {
        EXPECT_TRUE(k.starts_with(root + "/batch-oplog/")) << k;
    }
    EXPECT_GT(clock->now_ms.load(), 100000);
    EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - real_start)
                  .count(),
              5000);
    EXPECT_EQ(6u, backend_.BatchCount(kSourceA));
}

TEST_F(StreamCompactorTest, LaterChunkFailureAfterFewRetriesSucceeds) {
    for (int i = 0; i < 6; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 100 + i,
                                            100 + i, "seg-1")});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    const auto expected = ReplayFromScratch(backend_, kSourceA);

    // Same later chunk fails 5 times (< 8 no-new-progress budget) then
    // recovers.
    fault_store_->SetDownloadFailure("/objects/2.bin", 5);
    auto clock = std::make_shared<FakeClock>();
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    AttachFakeClock(*snapshot_svc, clock);
    const size_t chunk_fail_before = fault_store_->chunk_download_failures();

    bool present = false;
    auto recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    EXPECT_EQ(5u, fault_store_->chunk_download_failures() - chunk_fail_before);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(expected, *recovered);
    EXPECT_GT(clock->sleep_calls.load(), 0);
}

TEST_F(StreamCompactorTest, CompactorConvergesToFixedTargetUnderLiveWrites) {
    for (int i = 0; i < 10; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 100 + i,
                                            3000 + i, "seg-1")});
    }

    // When compactor's replay reads batch pages, live writer appends 25 more
    // batches so durable prefix advances from 10 to 35 mid-replay.
    bool appended = false;
    backend_.SetOnNextBatchRangeHook([this, &appended] {
        if (appended) return;
        appended = true;
        for (int i = 10; i < 35; ++i) {
            AppendBatch(kSourceA, {MakePutEntry("late-" + std::to_string(i),
                                                500 + i, 4000 + i, "seg-1")});
        }
    });

    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK, compactor->RunOnce());
    EXPECT_TRUE(appended);
    EXPECT_EQ(35u, backend_.BatchCount(kSourceA));

    std::string latest_value;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(
                                              kCluster, kSourceA),
                                          latest_value));
    auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(latest_value);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(10u, descriptor->last_included_batch_id);
    EXPECT_EQ(10u, descriptor->last_included_seq);

    // Snapshot (batch 10) + suffix (batches 11..35) == from-scratch replay.
    const auto full_35 = ReplayFromScratch(backend_, kSourceA);
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    bool present = false;
    auto recovered = RecoverViaService(*snapshot_svc, kSourceA, &present);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_TRUE(present);
    ExpectSameStreamState(full_35, *recovered);
    EXPECT_EQ(0u, backend_.delete_range_calls());
}

TEST_F(StreamCompactorTest, TargetAtOrBelowBaselineHandledExplicitly) {
    for (int i = 0; i < 5; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 10 + i,
                                            50 + i, "seg-1")});
    }
    auto compactor = MakeCompactor(kSourceA);
    ASSERT_EQ(ErrorCode::OK,
              compactor->RunOnce());  // snapshot at batch 5, seq 5

    for (int i = 5; i < 8; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("extra-" + std::to_string(i),
                                            10 + i, 80 + i, "seg-1")});
    }
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *fault_store_, root,
                                        kSourceA);

    {
        const DurablePrefix target{.batch_id = 5, .last_seq = 5};
        StandbyMetadataStore meta;
        StandbySegmentRegistry reg;
        auto res =
            provider.RestoreBaseline(meta, reg, nullptr, 0, {}, {}, &target);
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(5u, res->last_applied_batch_id);
        EXPECT_EQ(5u, res->last_applied_seq);
        EXPECT_EQ(5u, meta.GetKeyCount());
    }

    {
        // target < latest snapshot baseline (batch 3 < batch 5): snapshot path
        // reports non-progress Invalid cleanly (no underflow / PollOnce(0));
        // RestoreBaseline then converges full replay exactly to target 3.
        const DurablePrefix stale_target{.batch_id = 3, .last_seq = 3};
        StandbyMetadataStore meta;
        StandbySegmentRegistry reg;
        auto res = provider.RestoreBaseline(meta, reg, nullptr, 0, {}, {},
                                            &stale_target);
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(3u, res->last_applied_batch_id);
        EXPECT_EQ(3u, res->last_applied_seq);
        EXPECT_EQ(3u, res->last_included_batch_id);
        EXPECT_EQ(3u, meta.GetKeyCount());
    }
}

TEST_F(StreamCompactorTest, RebootstrapRequiredReturnsIncompleteNotEmpty) {
    for (int i = 0; i < 3; ++i) {
        AppendBatch(kSourceA, {MakePutEntry("obj-" + std::to_string(i), 10 + i,
                                            70 + i, "seg-1")});
    }
    const std::string floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster, kSourceA);

    // Case 1: enable_oplog_snapshot=false but floor already exists.
    ASSERT_EQ(ErrorCode::OK, backend_.Put(floor_key, "1"));
    auto legacy_svc = MakeService(false, backend_, nullptr);
    bool present = true;
    std::vector<StandbyObjectEntry> objects(1);
    std::vector<StandbySegmentInfo> segments(1);
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments(1);
    ErrorCode err = legacy_svc->RecoverStateFromOpLogStream(
        kSourceA, present, objects, segments, vsegments);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, err);
    EXPECT_FALSE(present);
    EXPECT_TRUE(objects.empty());
    EXPECT_TRUE(segments.empty());
    EXPECT_TRUE(vsegments.empty());

    // Case 2: fresh stream (floor absent at outer floor read); floor appears
    // after outer read before falling back to legacy loop.
    const std::string source_c = "10.0.0.3:50051";
    AppendBatch(source_c, {MakePutEntry("c-good", 100, 7001, "seg-c"),
                           MakeZeroReplicaIdPutEntry("c-bad")});
    const std::string floor_key_c =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster, source_c);
    int floor_gets = 0;
    backend_.SetOnKeyGetHook([&](const std::string& key) {
        if (key != floor_key_c) return;
        ++floor_gets;
        if (floor_gets == 2) {
            backend_.Put(floor_key_c, "1");
        }
    });
    auto snapshot_svc = MakeService(true, backend_, fault_store_.get());
    present = true;
    objects.assign(1, StandbyObjectEntry{});
    segments.assign(1, StandbySegmentInfo{});
    vsegments.assign(1, vsegment::PartitionVSegmentSnapshot{});
    err = snapshot_svc->RecoverStateFromOpLogStream(source_c, present, objects,
                                                    segments, vsegments);
    backend_.SetOnKeyGetHook(nullptr);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, err);
    EXPECT_FALSE(present);
    EXPECT_TRUE(objects.empty());
    EXPECT_TRUE(segments.empty());
    EXPECT_TRUE(vsegments.empty());
}

}  // namespace mooncake::test
