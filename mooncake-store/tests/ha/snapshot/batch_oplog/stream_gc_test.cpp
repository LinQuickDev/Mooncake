#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <ylt/struct_pack.hpp>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/batch_oplog_stream_compactor.h"
#include "ha/snapshot/batch_oplog/snapshot_file_lock.h"
#include "ha/snapshot/batch_oplog/snapshot_version_guard.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha/standby_metadata_store.h"
#include "types.h"

namespace mooncake::test {
namespace {

constexpr char kCluster[] = "stream-gc-cluster";
const std::string kSourceA = "10.0.0.1:50051";
const std::string kSourceB = "10.0.0.2:50051";

class InMemoryKv final : public HaKvBackend {
   public:
    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string k(key);
        auto e = get_errors_.find(k);
        if (e != get_errors_.end()) return e->second;
        auto it = values_.find(k);
        if (it == values_.end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        PutLocked(std::string(key), std::string(value));
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard<std::mutex> lock(mutex_);
        kvs.clear();
        for (auto it = values_.lower_bound(std::string(begin_key));
             it != values_.end() && std::string_view(it->first) < end_key;
             ++it) {
            if (limit != 0 && kvs.size() >= limit) break;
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
        for (const auto& c : txn.compares) {
            const auto it = values_.find(c.key);
            if (c.kind == KvCompareKind::kKeyNotExists) {
                if (it != values_.end())
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
            } else if (c.kind == KvCompareKind::kCreateRevisionEquals) {
                auto r = create_revisions_.find(c.key);
                if (it == values_.end() || r == create_revisions_.end() ||
                    r->second != c.expected_revision)
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
            } else if (it == values_.end() || it->second != c.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& p : txn.puts) PutLocked(p.key, p.value);
        return ErrorCode::OK;
    }

    void SetGetError(const std::string& key, ErrorCode error) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (error == ErrorCode::OK)
            get_errors_.erase(key);
        else
            get_errors_[key] = error;
    }

    EtcdRevisionId CreateRevision(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = create_revisions_.find(key);
        return it == create_revisions_.end() ? 0 : it->second;
    }

    size_t BatchCount(const std::string& source) const {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string prefix =
            std::string("/oplog/") + kCluster + "/" + source + "/batches/";
        size_t n = 0;
        for (const auto& [k, _] : values_)
            if (k.starts_with(prefix)) ++n;
        return n;
    }

    size_t delete_range_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return delete_range_calls_;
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
    EtcdRevisionId next_create_revision_{1};
    size_t delete_range_calls_{0};
};

class TrackingStore final : public SnapshotObjectStore {
   public:
    explicit TrackingStore(SnapshotObjectStore& inner) : inner_(inner) {}

    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        return inner_.UploadBuffer(key, buffer);
    }

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        std::function<void(const std::string&)> dhook;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (fail_reads_) {
                return tl::make_unexpected("simulated storage read timeout");
            }
            dhook = download_hook_;
        }
        if (dhook) dhook(key);  // outside mu_
        return inner_.DownloadBuffer(key, buffer);
    }

    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& data) override {
        return inner_.UploadString(key, data);
    }

    tl::expected<void, std::string> DownloadString(const std::string& key,
                                                   std::string& data) override {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (fail_reads_) {
                return tl::make_unexpected("simulated storage read timeout");
            }
        }
        return inner_.DownloadString(key, data);
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        std::function<void(const std::string&)> dhook;
        {
            std::lock_guard<std::mutex> lock(mu_);
            deleted_prefixes_.push_back(prefix);
            dhook = delete_hook_;
        }
        if (dhook) dhook(prefix);  // outside mu_
        return inner_.DeleteObjectsWithPrefix(prefix);
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix,
        std::vector<std::string>& object_keys) override {
        return inner_.ListObjectsWithPrefix(prefix, object_keys);
    }

    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (fail_reads_) {
                return tl::make_unexpected("simulated storage inspect timeout");
            }
        }
        return inner_.InspectObject(key);
    }

    bool IsNotFoundError(const std::string& error) const override {
        return inner_.IsNotFoundError(error);
    }

    std::string GetConnectionInfo() const override {
        return inner_.GetConnectionInfo();
    }

    std::optional<std::string> LocalBasePath() const override {
        if (hide_local_.load()) return std::nullopt;
        return inner_.LocalBasePath();
    }

    void SetHideLocal(bool hide) {
        std::lock_guard<std::mutex> lock(mu_);
        hide_local_ = hide;
    }

    void SetFailReads(bool value) {
        std::lock_guard<std::mutex> lock(mu_);
        fail_reads_ = value;
    }

    void SetDeleteHook(std::function<void(const std::string&)> hook) {
        std::lock_guard<std::mutex> lock(mu_);
        delete_hook_ = std::move(hook);
    }

    void SetDownloadHook(std::function<void(const std::string&)> hook) {
        std::lock_guard<std::mutex> lock(mu_);
        download_hook_ = std::move(hook);
    }

    std::vector<std::string> deleted_prefixes() const {
        std::lock_guard<std::mutex> lock(mu_);
        return deleted_prefixes_;
    }

    void ClearDeleted() {
        std::lock_guard<std::mutex> lock(mu_);
        deleted_prefixes_.clear();
    }

   private:
    SnapshotObjectStore& inner_;
    mutable std::mutex mu_;
    bool fail_reads_{false};
    std::atomic<bool> hide_local_{false};
    std::vector<std::string> deleted_prefixes_;
    std::function<void(const std::string&)> delete_hook_;
    std::function<void(const std::string&)> download_hook_;
};

OpLogEntry MakePutEntry(const std::string& key, uint64_t size,
                        ReplicaID replica_id) {
    MetadataPayload payload;
    payload.client_id = {1, 2};
    payload.size = size;
    Replica::Descriptor replica;
    replica.id = replica_id;
    replica.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor mem;
    mem.buffer_descriptor.transport_endpoint_ = "seg-gc";
    mem.buffer_descriptor.buffer_address_ = 0x10000 + size;
    mem.buffer_descriptor.size_ = size;
    replica.descriptor_variant = mem;
    payload.replicas = {replica};
    OpLogEntry entry;
    entry.op_type = OpType::PUT_END;
    entry.tenant_id = "default";
    entry.object_key = key;
    entry.payload = struct_pack::serialize<std::string>(payload);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    return entry;
}

std::set<std::string> ListCandidateDirs(SnapshotObjectStore& store,
                                        const std::string& stream_root) {
    const std::string ns = stream_root + "/batch-oplog/";
    std::vector<std::string> keys;
    std::set<std::string> dirs;
    if (!store.ListObjectsWithPrefix(ns, keys)) return dirs;
    for (const auto& k : keys) {
        if (!k.starts_with(ns)) continue;
        const size_t slash = k.find('/', ns.size());
        if (slash != std::string::npos) dirs.insert(k.substr(0, slash + 1));
    }
    return dirs;
}

class StreamSnapshotGcTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char pattern[] = "/tmp/mooncake-stream-gc-XXXXXX";
        const char* dir = mkdtemp(pattern);
        ASSERT_NE(nullptr, dir);
        root_ = dir;
        local_store_ = std::make_unique<LocalFileSnapshotObjectStore>(root_);
        store_ = std::make_unique<TrackingStore>(*local_store_);
        guard_ = std::make_shared<SnapshotVersionGuard>();
    }

    void TearDown() override {
        store_.reset();
        local_store_.reset();
        std::filesystem::remove_all(root_);
    }

    uint64_t AppendBatch(const std::string& source,
                         std::vector<OpLogEntry> entries) {
        ++batch_ids_[source];
        const uint64_t bid = batch_ids_[source];
        uint64_t& seq = next_seq_[source];
        if (seq == 0) seq = 1;
        OpLogBatchRecord batch;
        batch.batch_id = bid;
        for (auto& e : entries) {
            e.sequence_id = seq++;
            e.checksum = ComputeOpLogChecksum(e.payload);
            batch.entries.push_back(std::move(e));
        }
        batch.first_seq = batch.entries.front().sequence_id;
        batch.last_seq = batch.entries.back().sequence_id;
        EXPECT_EQ(ErrorCode::OK,
                  backend_.Put(BuildBatchRecordKey(kCluster, bid, source),
                               EncodeOpLogBatchRecord(batch)));
        EXPECT_EQ(
            ErrorCode::OK,
            backend_.Put(BuildDurablePrefixKey(kCluster, source),
                         EncodeDurablePrefix(
                             {.batch_id = bid, .last_seq = batch.last_seq})));
        return bid;
    }

    std::string ReadLatestPointer(const std::string& source) {
        std::string ptr;
        EXPECT_EQ(
            ErrorCode::OK,
            backend_.Get(ha::BuildBatchOpLogSnapshotLatestKey(kCluster, source),
                         ptr));
        return ptr;
    }

    std::string ReadLatestId(const std::string& source) {
        auto desc =
            ha::DecodeBatchOpLogSnapshotDescriptor(ReadLatestPointer(source));
        EXPECT_TRUE(desc.has_value());
        return desc ? desc->snapshot_id : std::string();
    }

    BatchOpLogStreamCompactor::LeaseFactory LeaseFactoryFor(
        const std::string& source, uint64_t seed) {
        auto counter = std::make_shared<uint64_t>(seed);
        return [this, source, counter]() {
            const std::string token = std::to_string(++(*counter));
            const std::string lock_key =
                ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, source);
            backend_.Put(lock_key, token);
            return SnapshotMaintenanceLease::MakeForTesting(
                kCluster, token, backend_.CreateRevision(lock_key), source);
        };
    }

    std::vector<std::string> ProduceGenerations(const std::string& source,
                                                int n,
                                                bool gc_enabled = false) {
        std::vector<std::string> ids;
        BatchOpLogStreamCompactorGcOptions gc_opts;
        gc_opts.enabled = gc_enabled;
        gc_opts.max_prefixes_per_round = 16;
        gc_opts.version_guard = guard_;
        BatchOpLogStreamCompactor compactor(
            backend_, *store_, kCluster, source, 60, 2,
            LeaseFactoryFor(source, source == kSourceA ? 700 : 2000), gc_opts);
        for (int i = 0; i < n; ++i) {
            const std::string key =
                "k-" + source.substr(0, 6) + "-" + std::to_string(i);
            AppendBatch(source, {MakePutEntry(key, 100 + i, 5000 + i)});
            EXPECT_EQ(ErrorCode::OK, compactor.RunOnce());
            ids.push_back(ReadLatestId(source));
        }
        return ids;
    }

    std::unique_ptr<SnapshotMaintenanceLease> NewHeldLease(
        const std::string& source, const std::string& token) {
        const std::string lock_key =
            ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, source);
        backend_.Put(lock_key, token);
        return SnapshotMaintenanceLease::MakeForTesting(
            kCluster, token, backend_.CreateRevision(lock_key), source);
    }

    BatchOpLogSnapshotGc MakeGc(const std::string& source,
                                const std::string& root) {
        return BatchOpLogSnapshotGc(backend_, *store_, kCluster, root, source);
    }

    PerStreamSnapshotGcOptions MakeOpts(size_t limit) {
        PerStreamSnapshotGcOptions opts;
        opts.max_prefixes_per_round = limit;
        opts.version_guard = guard_;
        return opts;
    }

    std::string PrefixOf(const std::string& root,
                         const std::string& snapshot_id) const {
        return ha::BuildBatchOpLogSnapshotArtifactPrefix(root, snapshot_id);
    }

    std::string root_;
    InMemoryKv backend_;
    std::unique_ptr<LocalFileSnapshotObjectStore> local_store_;
    std::unique_ptr<TrackingStore> store_;
    std::shared_ptr<SnapshotVersionGuard> guard_;

   private:
    std::map<std::string, uint64_t> next_seq_;
    std::map<std::string, uint64_t> batch_ids_;
};

}  // namespace

TEST_F(StreamSnapshotGcTest, DefaultCompactorNeverReclaimsOldSnapshots) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    auto dirs = ListCandidateDirs(*store_, root);
    ASSERT_EQ(4u, dirs.size());
    for (const auto& id : ids) {
        EXPECT_TRUE(dirs.contains(PrefixOf(root, id)));
    }

    BatchOpLogStreamCompactor idle_compactor(backend_, *store_, kCluster,
                                             kSourceA, 60, 2);
    EXPECT_EQ(ErrorCode::OK, idle_compactor.RunOnce());
    EXPECT_EQ(dirs, ListCandidateDirs(*store_, root));
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    EXPECT_EQ(0u, backend_.delete_range_calls());
    EXPECT_EQ(4u, backend_.BatchCount(kSourceA));
}

TEST_F(StreamSnapshotGcTest, RetainsTwoGenerationsAndLimitsPerRound) {
    const auto ids = ProduceGenerations(kSourceA, 6, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string orphan1 = root + "/batch-oplog/50-999/";
    const std::string orphan2 = root + "/batch-oplog/60-999/";
    const std::string non_canonical = root + "/batch-oplog/not-a-snap/";
    const std::string loose_file = root + "/batch-oplog/loose.txt";
    ASSERT_TRUE(store_->UploadBuffer(orphan1 + "objects/0.bin", {1, 2, 3}));
    ASSERT_TRUE(store_->UploadBuffer(orphan2 + "objects/0.bin", {4, 5, 6}));
    ASSERT_TRUE(store_->UploadBuffer(non_canonical + "junk.bin", {7, 8, 9}));
    ASSERT_TRUE(store_->UploadString(loose_file, "loose"));

    auto lease = NewHeldLease(kSourceA, "900");
    auto gc = MakeGc(kSourceA, root);
    size_t deleted = 0;

    // Round 1 limit 2 -> oldest unreferenced published ids[0], ids[1].
    ASSERT_EQ(ErrorCode::OK, gc.RunPerStream(*lease, MakeOpts(2), deleted));
    EXPECT_EQ(2u, deleted);
    auto dirs = ListCandidateDirs(*store_, root);
    EXPECT_FALSE(dirs.contains(PrefixOf(root, ids[0])));
    EXPECT_FALSE(dirs.contains(PrefixOf(root, ids[1])));
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[2])));
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[5])));

    // Round 2 limit 2 -> ids[2], ids[3]; ids[4] is fallback and stays.
    ASSERT_EQ(ErrorCode::OK, gc.RunPerStream(*lease, MakeOpts(2), deleted));
    EXPECT_EQ(2u, deleted);
    ASSERT_EQ(ErrorCode::OK, gc.RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(2u, deleted);  // remaining unprotected = 2 orphans only
    EXPECT_EQ(6u, store_->deleted_prefixes().size());

    dirs = ListCandidateDirs(*store_, root);
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[5])));  // latest
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[4])));  // fallback
    EXPECT_TRUE(dirs.contains(non_canonical));           // not canonical id
    EXPECT_EQ(3u, dirs.size());  // latest + fallback + non_canonical

    std::vector<std::string> extra_files;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(non_canonical, extra_files));
    EXPECT_EQ(1u, extra_files.size());
    EXPECT_TRUE(store_->InspectObject(loose_file).has_value());

    // Latest and fallback both restore from snapshot with all 6 objects.
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *store_, root,
                                        kSourceA, guard_);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    auto res = provider.RestoreBaseline(meta, reg);
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(res->from_snapshot);
    EXPECT_EQ(6u, meta.GetKeyCount());

    EXPECT_EQ(0u, backend_.delete_range_calls());
    EXPECT_EQ(6u, backend_.BatchCount(kSourceA));
    std::string floor;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_.Get(ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                               kCluster, kSourceA),
                           floor));
}

TEST_F(StreamSnapshotGcTest, SkipsWhenFewerThanTwoOrSameSnapshot) {
    const std::string root_b =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceB);
    ProduceGenerations(kSourceB, 1, false);  // only latest, no fallback
    const std::string b_snapshot_dir = PrefixOf(root_b, ReadLatestId(kSourceB));
    ASSERT_TRUE(
        store_->UploadBuffer(root_b + "/batch-oplog/5-999/orphan.bin", {1}));

    auto lease_b = NewHeldLease(kSourceB, "901");
    size_t deleted = 99;
    EXPECT_EQ(
        ErrorCode::OK,
        MakeGc(kSourceB, root_b).RunPerStream(*lease_b, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    std::vector<std::string> files;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(b_snapshot_dir, files));
    EXPECT_FALSE(files.empty());

    // Stream A: latest and fallback point to the SAME snapshot -> not 2 gens.
    ProduceGenerations(kSourceA, 2, false);
    const std::string root_a =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    ASSERT_EQ(
        ErrorCode::OK,
        backend_.Put(ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, kSourceA),
                     ReadLatestPointer(kSourceA)));
    auto lease_a = NewHeldLease(kSourceA, "902");
    store_->ClearDeleted();
    deleted = 99;
    EXPECT_EQ(
        ErrorCode::OK,
        MakeGc(kSourceA, root_a).RunPerStream(*lease_a, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    EXPECT_EQ(2u, ListCandidateDirs(*store_, root_a).size());
}

TEST_F(StreamSnapshotGcTest, LeaseLossWrongLeaseAndWrongRootNeverDelete) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);

    // (a) Released lease -> fail, nothing deleted.
    auto released_lease = NewHeldLease(kSourceA, "900");
    ASSERT_EQ(ErrorCode::OK, released_lease->Release());
    size_t deleted = 99;
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              MakeGc(kSourceA, root)
                  .RunPerStream(*released_lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());

    // (b) Lease minted for another stream -> INVALID_PARAMS, no deletion.
    auto other_lease = NewHeldLease(kSourceB, "901");
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              MakeGc(kSourceA, root)
                  .RunPerStream(*other_lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);

    // (c) Global root or another root -> rejected.
    auto gc_global =
        MakeGc(kSourceA, ha::BuildBatchOpLogSnapshotRoot(kCluster));
    auto lease_ok = NewHeldLease(kSourceA, "902");
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              gc_global.RunPerStream(*lease_ok, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);

    // (d) Missing version guard -> rejected.
    PerStreamSnapshotGcOptions no_guard;
    no_guard.max_prefixes_per_round = 10;
    no_guard.version_guard = nullptr;
    EXPECT_EQ(
        ErrorCode::INVALID_PARAMS,
        MakeGc(kSourceA, root).RunPerStream(*lease_ok, no_guard, deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_EQ(4u, ListCandidateDirs(*store_, root).size());

    // (e) Mid-deletion local lease release stops after current prefix.
    store_->ClearDeleted();
    std::atomic<int> deletes_done{0};
    store_->SetDeleteHook([&](const std::string&) {
        if (++deletes_done == 1) {
            (void)lease_ok->Release();
        }
    });
    deleted = 0;
    EXPECT_EQ(
        ErrorCode::ETCD_TRANSACTION_FAIL,
        MakeGc(kSourceA, root).RunPerStream(*lease_ok, MakeOpts(10), deleted));
    store_->SetDeleteHook(nullptr);
    EXPECT_EQ(1u, deleted);
    EXPECT_EQ(1u, store_->deleted_prefixes().size());
    // latest and fallback still untouched.
    std::vector<std::string> latest_files;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(PrefixOf(root, ids.back()),
                                              latest_files));
    EXPECT_FALSE(latest_files.empty());
}

TEST_F(StreamSnapshotGcTest, MidDeleteExternalLeaseStealAndCancelStop) {
    const auto ids = ProduceGenerations(kSourceA, 5, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    // 5 gens -> unprotected old = ids[0], ids[1], ids[2] (3 candidates).
    auto lease = NewHeldLease(kSourceA, "910");
    const std::string maintenance_key = lease->lock_key();

    store_->SetDeleteHook([&](const std::string&) {
        // Simulate another lease holder stealing the lock after 1st delete.
        backend_.Put(maintenance_key, "999999");
    });
    size_t deleted = 0;
    EXPECT_EQ(
        ErrorCode::ETCD_TRANSACTION_FAIL,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    store_->SetDeleteHook(nullptr);
    EXPECT_EQ(1u, deleted);
    EXPECT_EQ(1u, store_->deleted_prefixes().size());
    EXPECT_FALSE(
        ListCandidateDirs(*store_, root).contains(PrefixOf(root, ids[0])));
    EXPECT_TRUE(
        ListCandidateDirs(*store_, root).contains(PrefixOf(root, ids[2])));

    // cancelled flag mid-loop -> stops after 1st delete.
    store_->ClearDeleted();
    std::atomic<bool> cancel_flag{false};
    auto lease2 = NewHeldLease(kSourceA, "911");
    store_->SetDeleteHook([&](const std::string&) { cancel_flag.store(true); });
    deleted = 0;
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              MakeGc(kSourceA, root)
                  .RunPerStream(*lease2, MakeOpts(10), deleted,
                                [&] { return cancel_flag.load(); }));
    store_->SetDeleteHook(nullptr);
    EXPECT_EQ(1u, deleted);
}

TEST_F(StreamSnapshotGcTest, PointerReadAndIntegrityErrorsNeverDelete) {
    ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, kSourceA);
    auto lease = NewHeldLease(kSourceA, "920");

    // (a) Pointer Get transient error.
    backend_.SetGetError(fallback_key, ErrorCode::ETCD_OPERATION_ERROR);
    size_t deleted = 99;
    EXPECT_EQ(
        ErrorCode::ETCD_OPERATION_ERROR,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    backend_.SetGetError(fallback_key, ErrorCode::OK);

    // (b) Store read/inspect failure -> integrity unknown.
    store_->SetFailReads(true);
    EXPECT_NE(
        ErrorCode::OK,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    store_->SetFailReads(false);
    EXPECT_TRUE(store_->deleted_prefixes().empty());

    // (c) Corrupt fallback manifest bytes in storage.
    std::string fallback_ptr;
    ASSERT_EQ(ErrorCode::OK, backend_.Get(fallback_key, fallback_ptr));
    auto fdesc = ha::DecodeBatchOpLogSnapshotDescriptor(fallback_ptr);
    ASSERT_TRUE(fdesc.has_value());
    ASSERT_TRUE(store_->UploadString(fdesc->manifest_key, "corrupted"));
    EXPECT_NE(
        ErrorCode::OK,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    EXPECT_EQ(4u, ListCandidateDirs(*store_, root).size());
}

TEST_F(StreamSnapshotGcTest, PinnedVersionSkippedUntilReleased) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);

    std::mutex cv_mu;
    std::condition_variable cv;
    bool pin_ready = false;
    bool release_pin = false;
    bool pin_valid = false;

    // Different thread holds the shared pin; GC runs on main thread so GC's
    // exclusive try_lock never runs on a thread already holding a shared lock
    // of the same shared_mutex (avoids standard UB).
    std::thread holder([&] {
        auto pin = guard_->AcquireShared(ids[0]);
        bool ok = pin.owns_lock();
        {
            std::lock_guard<std::mutex> lock(cv_mu);
            pin_valid = ok;
            pin_ready = true;
        }
        cv.notify_all();
        {
            std::unique_lock<std::mutex> lock(cv_mu);
            cv.wait_for(lock, std::chrono::seconds(5),
                        [&] { return release_pin; });
        }
        pin = SnapshotVersionGuard::SharedPin{};
    });

    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5), [&] { return pin_ready; });
    }

    auto lease = NewHeldLease(kSourceA, "930");
    size_t first_deleted = 0;
    ErrorCode first_err =
        MakeGc(kSourceA, root)
            .RunPerStream(*lease, MakeOpts(10), first_deleted);

    {
        std::lock_guard<std::mutex> lock(cv_mu);
        release_pin = true;
    }
    cv.notify_all();
    holder.join();

    EXPECT_TRUE(pin_valid);
    EXPECT_EQ(ErrorCode::OK, first_err);
    EXPECT_EQ(1u, first_deleted);  // ids[1] deleted; ids[0] pinned and skipped
    // Re-check state after holder joined and pin released.
    EXPECT_FALSE(
        ListCandidateDirs(*store_, root).contains(PrefixOf(root, ids[1])));

    size_t second_deleted = 0;
    EXPECT_EQ(ErrorCode::OK,
              MakeGc(kSourceA, root)
                  .RunPerStream(*lease, MakeOpts(10), second_deleted));
    EXPECT_EQ(1u, second_deleted);  // ids[0] now unpinned and reclaimed
    const auto dirs = ListCandidateDirs(*store_, root);
    EXPECT_EQ(2u, dirs.size());
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[3])));
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[2])));
}

TEST_F(StreamSnapshotGcTest, ConcurrentPinnedReaderNeverLosesFilesMidRead) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    std::vector<std::string> files0;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(PrefixOf(root, ids[0]), files0));
    ASSERT_FALSE(files0.empty());

    std::mutex cv_mu;
    std::condition_variable cv;
    bool pin_held = false;
    bool gc_done = false;
    bool all_downloaded = false;

    std::thread reader([&] {
        auto pin = guard_->AcquireShared(ids[0]);
        {
            std::lock_guard<std::mutex> lock(cv_mu);
            pin_held = true;
        }
        cv.notify_all();
        {
            std::unique_lock<std::mutex> lock(cv_mu);
            cv.wait_for(lock, std::chrono::seconds(5), [&] { return gc_done; });
        }
        size_t ok = 0;
        for (const auto& k : files0) {
            std::vector<uint8_t> bytes;
            if (local_store_->DownloadBuffer(k, bytes)) ++ok;
        }
        all_downloaded = (ok == files0.size());
    });

    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5), [&] { return pin_held; });
    }
    auto lease = NewHeldLease(kSourceA, "940");
    size_t deleted = 0;
    const ErrorCode gc_err =
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted);
    {
        std::lock_guard<std::mutex> lock(cv_mu);
        gc_done = true;
    }
    cv.notify_all();
    reader.join();

    EXPECT_EQ(ErrorCode::OK, gc_err);
    EXPECT_TRUE(all_downloaded);  // reader read every artifact of its version
    EXPECT_TRUE(
        ListCandidateDirs(*store_, root).contains(PrefixOf(root, ids[0])));
    EXPECT_FALSE(
        ListCandidateDirs(*store_, root).contains(PrefixOf(root, ids[1])));
}

TEST_F(StreamSnapshotGcTest, GcExclusiveDeleteBlocksReaderFromHalfDelete) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string target_prefix = PrefixOf(root, ids[0]);
    std::vector<std::string> files0;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(target_prefix, files0));
    ASSERT_FALSE(files0.empty());

    std::mutex cv_mu;
    std::condition_variable cv;
    bool inside_delete = false;
    bool allow_finish_delete = false;

    store_->SetDeleteHook([&](const std::string& prefix) {
        if (prefix != target_prefix) return;
        std::unique_lock<std::mutex> lock(cv_mu);
        inside_delete = true;
        cv.notify_all();
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return allow_finish_delete; });
    });

    auto lease = NewHeldLease(kSourceA, "941");
    size_t gc_deleted = 0;
    ErrorCode gc_err = ErrorCode::INTERNAL_ERROR;
    std::thread gc_thread([&] {
        gc_err = MakeGc(kSourceA, root)
                     .RunPerStream(*lease, MakeOpts(10), gc_deleted);
    });

    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return inside_delete; });
    }

    size_t reader_success = 0;
    bool reader_got_shared_after = false;
    std::thread reader([&] {
        // Blocks on exclusive pin until GC finishes deleting prefix 0.
        auto pin = guard_->AcquireShared(ids[0]);
        for (const auto& k : files0) {
            std::vector<uint8_t> bytes;
            if (local_store_->DownloadBuffer(k, bytes)) ++reader_success;
        }
        reader_got_shared_after = true;
    });

    {
        std::lock_guard<std::mutex> lock(cv_mu);
        allow_finish_delete = true;
    }
    cv.notify_all();
    gc_thread.join();
    reader.join();
    store_->SetDeleteHook(nullptr);

    EXPECT_EQ(ErrorCode::OK, gc_err);
    EXPECT_TRUE(reader_got_shared_after);
    // Reader ran strictly after deletion completed: read 0 files (no partial
    // directory observation between deleted chunk 0 and surviving chunk 1).
    EXPECT_EQ(0u, reader_success);
    EXPECT_FALSE(ListCandidateDirs(*store_, root).contains(target_prefix));
}

TEST_F(StreamSnapshotGcTest, ProviderPinsSnapshotDuringChunkRestore) {
    const auto ids = ProduceGenerations(kSourceA, 3, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string latest_id = ids.back();

    std::mutex cv_mu;
    std::condition_variable cv;
    bool in_chunk_download = false;
    bool allow_continue = false;

    store_->SetDownloadHook([&](const std::string& key) {
        if (key.find("/objects/") == std::string::npos) return;
        std::unique_lock<std::mutex> lock(cv_mu);
        if (in_chunk_download) return;  // only pause first chunk
        in_chunk_download = true;
        cv.notify_all();
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return allow_continue; });
    });

    BatchOpLogSnapshotProvider provider(kCluster, backend_, *store_, root,
                                        kSourceA, guard_);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    tl::expected<BatchOpLogSnapshotRestoreResult, ErrorCode> result =
        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);

    std::thread reader([&] { result = provider.RestoreBaseline(meta, reg); });
    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return in_chunk_download; });
    }
    bool excl_locked_while_reader_active = true;
    {
        auto excl = guard_->TryAcquireExclusive(latest_id);
        excl_locked_while_reader_active = excl.owns_lock();
    }
    {
        std::lock_guard<std::mutex> lock(cv_mu);
        allow_continue = true;
    }
    cv.notify_all();
    reader.join();
    store_->SetDownloadHook(nullptr);

    EXPECT_FALSE(excl_locked_while_reader_active);
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(result->from_snapshot);
}

TEST_F(StreamSnapshotGcTest, CrossStreamIsolation) {
    const auto ids_a = ProduceGenerations(kSourceA, 4, false);
    const auto ids_b = ProduceGenerations(kSourceB, 3, false);
    const std::string root_a =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string root_b =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceB);
    const std::string global_root = ha::BuildBatchOpLogSnapshotRoot(kCluster);
    const std::string global_probe = global_root + "/batch-oplog/1-1/probe.bin";
    ASSERT_TRUE(store_->UploadBuffer(global_probe, {1, 2}));

    const std::string b_latest_before = ReadLatestPointer(kSourceB);
    auto lease_a = NewHeldLease(kSourceA, "950");
    size_t deleted = 0;
    ASSERT_EQ(
        ErrorCode::OK,
        MakeGc(kSourceA, root_a).RunPerStream(*lease_a, MakeOpts(10), deleted));
    EXPECT_EQ(2u, deleted);

    EXPECT_EQ(ListCandidateDirs(*store_, root_b).size(), 3u);
    for (const auto& id : ids_b) {
        EXPECT_TRUE(
            ListCandidateDirs(*store_, root_b).contains(PrefixOf(root_b, id)));
    }
    EXPECT_EQ(b_latest_before, ReadLatestPointer(kSourceB));
    EXPECT_EQ(2u, store_->deleted_prefixes().size());
    EXPECT_TRUE(store_->InspectObject(global_probe).has_value());
    (void)ids_a;

    // A's lease cannot be used to run GC on B's root.
    EXPECT_EQ(
        ErrorCode::INVALID_PARAMS,
        MakeGc(kSourceB, root_b).RunPerStream(*lease_a, MakeOpts(10), deleted));
    EXPECT_EQ(3u, ListCandidateDirs(*store_, root_b).size());
}

TEST_F(StreamSnapshotGcTest,
       CompactorIntegratedGcEnabledKeepsLatestAndFallback) {
    const auto ids = ProduceGenerations(kSourceA, 5, true);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const auto dirs = ListCandidateDirs(*store_, root);
    EXPECT_EQ(2u, dirs.size());
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[4])));
    EXPECT_TRUE(dirs.contains(PrefixOf(root, ids[3])));
    EXPECT_FALSE(dirs.contains(PrefixOf(root, ids[0])));

    BatchOpLogSnapshotProvider provider(kCluster, backend_, *store_, root,
                                        kSourceA, guard_);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    auto res = provider.RestoreBaseline(meta, reg);
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(res->from_snapshot);
    EXPECT_EQ(5u, meta.GetKeyCount());
    EXPECT_EQ(5u, backend_.BatchCount(kSourceA));
    EXPECT_EQ(0u, backend_.delete_range_calls());
}

TEST_F(StreamSnapshotGcTest, GuardPinsSurviveGuardDestructionAndMoveAssign) {
    std::shared_ptr<SnapshotVersionGuard> guard =
        std::make_shared<SnapshotVersionGuard>();

    // 1) Guard alive: move-assignment releases old lock and transfers new lock.
    auto p1 = guard->AcquireShared("a");
    auto p2 = guard->AcquireShared("b");
    auto x1 = guard->TryAcquireExclusive("c");
    auto x2 = guard->TryAcquireExclusive("d");
    ASSERT_TRUE(x1.owns_lock() && x2.owns_lock());

    p2 = std::move(p1);  // releases old "b" lock, takes "a" lock
    x2 = std::move(x1);  // releases old "d" lock, takes "c" exclusive lock

    // Check from OTHER threads (never re-lock shared_mutex on same thread).
    bool b_free = false, d_free = false, a_busy = false, c_busy = false;
    std::thread t1([&] {
        auto e = guard->TryAcquireExclusive("b");
        b_free = e.owns_lock();
        auto e2 = guard->TryAcquireExclusive("d");
        d_free = e2.owns_lock();
    });
    std::thread t2([&] {
        auto e = guard->TryAcquireExclusive("a");
        a_busy = !e.owns_lock();
        auto e2 = guard->TryAcquireExclusive("c");
        c_busy = !e2.owns_lock();
    });
    t1.join();
    t2.join();
    EXPECT_TRUE(b_free);
    EXPECT_TRUE(d_free);
    EXPECT_TRUE(a_busy);
    EXPECT_TRUE(c_busy);

    // 2) Destroy guard BEFORE pins; then move-assign and destroy pins.
    guard.reset();
    p1 = std::move(p2);  // moved-from pin after guard destruction
    x1 = std::move(x2);
    p2 =
        SnapshotVersionGuard::SharedPin{};  // default empty into moved-from pin
    x2 = SnapshotVersionGuard::ExclusivePin{};
    // Pins still holding locks ("a" shared in p1, "c" exclusive in x1) destruct
    // here after guard is gone; must unlock before Entry destruction.
}

TEST_F(StreamSnapshotGcTest, GuardConcurrentPruneOver64EntriesStaysSafe) {
    SnapshotVersionGuard guard;
    constexpr int kKeys = 160;
    std::vector<std::thread> threads;
    std::atomic<int> shared_acquired{0};
    std::atomic<int> excl_acquired{0};
    std::atomic<bool> bad_pin{false};

    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 250; ++i) {
                const std::string key =
                    "k-" + std::to_string((t * 23 + i * 7) % kKeys);
                if (i % 5 == 0) {
                    auto ex = guard.TryAcquireExclusive(key);
                    if (ex.owns_lock()) {
                        excl_acquired.fetch_add(1);
                    }
                } else {
                    auto sh = guard.AcquireShared(key);
                    if (!sh.owns_lock()) bad_pin.store(true);
                    shared_acquired.fetch_add(1);
                    // Hold across a prune trigger from peers (>64 keys).
                }
            }
        });
    }
    for (auto& th : threads) th.join();

    EXPECT_FALSE(bad_pin.load());
    EXPECT_GT(shared_acquired.load(), 1000);
    EXPECT_GT(excl_acquired.load(), 0);

    // PruneLocked only triggers when map size >= 64: after concurrency map may
    // hold 1..63 expired weak entries (or up to 160). Acquire 64 DISTINCT new
    // shared pins simultaneously in a vector -> map size >= 64 while every one
    // of those 64 entries is alive (cannot be pruned while pins held).
    std::vector<SnapshotVersionGuard::SharedPin> pins;
    pins.reserve(64);
    for (int i = 0; i < 64; ++i) {
        pins.emplace_back(
            guard.AcquireShared("post-concurrency-" + std::to_string(i)));
        EXPECT_TRUE(pins.back().owns_lock());
    }
    EXPECT_GE(guard.size_for_testing(), 64u);
    // Release all 64 together: now ALL entries in map are expired and size>=64.
    pins.clear();
    {
        auto trigger = guard.AcquireShared("prune-trigger-after-all-released");
        EXPECT_TRUE(trigger.owns_lock());
        EXPECT_EQ(1u, guard.size_for_testing());
    }

    // Every key's mutex is unlocked and usable after all threads joined.
    for (int k = 0; k < kKeys; ++k) {
        auto ex = guard.TryAcquireExclusive("k-" + std::to_string(k));
        ASSERT_TRUE(ex.owns_lock()) << k;
    }
}

TEST_F(StreamSnapshotGcTest, TwoIndependentInstancesFlockSerializeReaderAndGc) {
    const auto ids = ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);

    // Independent store instance 2 and independent in-memory guard (must not
    // rely on sharing guard_ between instances).
    LocalFileSnapshotObjectStore instance2_store(root_);
    auto other_guard = std::make_shared<SnapshotVersionGuard>();
    const std::string lock_path =
        BuildLocalStreamLockPath(instance2_store, root);
    ASSERT_FALSE(lock_path.empty());
    EXPECT_EQ(lock_path.find("/batch-oplog/"), std::string::npos);
    EXPECT_EQ(BuildLocalStreamLockPath(*store_, root), lock_path);

    const std::string latest_snapshot_id = ids.back();
    std::vector<std::string> latest_files;
    ASSERT_TRUE(store_->ListObjectsWithPrefix(
        PrefixOf(root, latest_snapshot_id), latest_files));
    ASSERT_FALSE(latest_files.empty());

    std::mutex cv_mu;
    std::condition_variable cv;
    bool reader_got_lock_and_pointer = false;
    bool reader_flock_ok = false;
    bool allow_reader_finish = false;
    size_t reader_downloads_ok = 0;
    std::string pointer_value_read_inside_lock;

    std::thread reader([&] {
        SnapshotFlockGuard flock;
        const ErrorCode lerr =
            SnapshotFlockGuard::AcquireShared(lock_path, flock);
        if (lerr == ErrorCode::OK && flock.holds_lock()) {
            reader_flock_ok = true;
            // Read pointer AFTER holding shared flock.
            std::string ptr;
            if (backend_.Get(
                    ha::BuildBatchOpLogSnapshotLatestKey(kCluster, kSourceA),
                    ptr) == ErrorCode::OK) {
                pointer_value_read_inside_lock = ptr;
            }
            {
                std::lock_guard<std::mutex> lock(cv_mu);
                reader_got_lock_and_pointer = true;
            }
            cv.notify_all();
            {
                std::unique_lock<std::mutex> lock(cv_mu);
                cv.wait_for(lock, std::chrono::seconds(5),
                            [&] { return allow_reader_finish; });
            }
            size_t ok = 0;
            for (const auto& k : latest_files) {
                std::vector<uint8_t> bytes;
                if (instance2_store.DownloadBuffer(k, bytes)) ++ok;
            }
            reader_downloads_ok = ok;
        } else {
            std::lock_guard<std::mutex> lock(cv_mu);
            reader_got_lock_and_pointer = true;
        }
        cv.notify_all();
        // flock guard released at scope exit (LOCK_UN + close, file kept).
    });

    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return reader_got_lock_and_pointer; });
    }

    // Instance 1 GC uses its own store/guard (no shared SnapshotVersionGuard).
    auto gc_guard = std::make_shared<SnapshotVersionGuard>();
    PerStreamSnapshotGcOptions opts1;
    opts1.max_prefixes_per_round = 10;
    opts1.version_guard = gc_guard;
    auto lease1 = NewHeldLease(kSourceA, "960");
    size_t gc1_deleted = 99;
    const ErrorCode gc1_err =
        MakeGc(kSourceA, root).RunPerStream(*lease1, opts1, gc1_deleted);

    {
        std::lock_guard<std::mutex> lock(cv_mu);
        allow_reader_finish = true;
    }
    cv.notify_all();
    reader.join();

    EXPECT_TRUE(reader_flock_ok);
    EXPECT_EQ(ReadLatestPointer(kSourceA), pointer_value_read_inside_lock);
    EXPECT_EQ(ErrorCode::OK, gc1_err);
    EXPECT_EQ(0u, gc1_deleted);  // contended on cross-process flock -> skip
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    EXPECT_EQ(latest_files.size(), reader_downloads_ok);

    // Lock file persists on disk outside GC candidate prefix.
    EXPECT_TRUE(std::filesystem::exists(lock_path));
    std::vector<std::string> gc_dir_keys;
    ASSERT_TRUE(
        store_->ListObjectsWithPrefix(root + "/batch-oplog/", gc_dir_keys));
    for (const auto& k : gc_dir_keys) {
        EXPECT_EQ(k.find("maintenance.lock"), std::string::npos);
    }

    // After reader released shared flock, instance-1 GC can run and old
    // versions are reclaimed while lock file still remains.
    auto gc2_lease = NewHeldLease(kSourceA, "961");
    size_t gc2_deleted = 0;
    EXPECT_EQ(
        ErrorCode::OK,
        MakeGc(kSourceA, root).RunPerStream(*gc2_lease, opts1, gc2_deleted));
}

struct SharedAcquireOutcome {
    ErrorCode err{ErrorCode::OK};
    bool held{true};
    int64_t elapsed_ms{0};
};

TEST_F(StreamSnapshotGcTest,
       FlockSharedNonBlockingReturnsRetryableWhileExclusiveHeld) {
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string lock_path = BuildLocalStreamLockPath(*local_store_, root);

    SnapshotFlockGuard exclusive_lock;
    ASSERT_EQ(
        SnapshotFlockGuard::ExclusiveResult::kAcquired,
        SnapshotFlockGuard::TryAcquireExclusive(lock_path, exclusive_lock));

    auto future = std::async(std::launch::async, [&]() {
        const auto t0 = std::chrono::steady_clock::now();
        SnapshotFlockGuard shared;
        const ErrorCode err =
            SnapshotFlockGuard::AcquireShared(lock_path, shared);
        const int64_t ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        return SharedAcquireOutcome{err, shared.holds_lock(), ms};
    });

    const auto status = future.wait_for(std::chrono::seconds(2));
    const bool finished_fast = (status == std::future_status::ready);
    // Always release exclusive lock before future.get() so a regressed
    // blocking implementation would still join without hanging the test.
    exclusive_lock.Reset();
    SharedAcquireOutcome outcome = future.get();

    EXPECT_TRUE(finished_fast);
    EXPECT_LT(outcome.elapsed_ms, 2000);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, outcome.err);  // retryable
    EXPECT_FALSE(outcome.held);
    EXPECT_TRUE(std::filesystem::exists(lock_path));

    // After exclusive lock released, shared lock acquisition succeeds.
    SnapshotFlockGuard second;
    EXPECT_EQ(ErrorCode::OK,
              SnapshotFlockGuard::AcquireShared(lock_path, second));
    EXPECT_TRUE(second.holds_lock());
}

TEST_F(StreamSnapshotGcTest, ProviderLockContentionReturnsRetryableNotEmpty) {
    ProduceGenerations(kSourceA, 2, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string lock_path = BuildLocalStreamLockPath(*local_store_, root);

    SnapshotFlockGuard exclusive_lock;
    ASSERT_EQ(
        SnapshotFlockGuard::ExclusiveResult::kAcquired,
        SnapshotFlockGuard::TryAcquireExclusive(lock_path, exclusive_lock));
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *store_, root,
                                        kSourceA, nullptr, lock_path);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    auto res = provider.RestoreBaseline(meta, reg);
    exclusive_lock.Reset();

    // Must return retryable error (in master is_transient_error set) and never
    // return OK with an empty stream state.
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, res.error());
    EXPECT_EQ(0u, meta.GetKeyCount());

    // Once exclusive lock released, provider succeeds from snapshot.
    auto ok_res = provider.RestoreBaseline(meta, reg);
    ASSERT_TRUE(ok_res.has_value());
    EXPECT_TRUE(ok_res->from_snapshot);
    EXPECT_GT(meta.GetKeyCount(), 0u);
}

TEST_F(StreamSnapshotGcTest, NonLocalBackendOrLockFailureNeverDeletes) {
    ProduceGenerations(kSourceA, 4, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    auto lease = NewHeldLease(kSourceA, "970");

    // (a) Backend reports no local base path (non-local store) ->
    // NOT_SUPPORTED.
    store_->SetHideLocal(true);
    size_t deleted = 99;
    EXPECT_EQ(
        ErrorCode::NOT_SUPPORTED,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    store_->SetHideLocal(false);

    // (b) Lock path occupied by a directory -> open(O_RDWR) fails EISDIR.
    const std::string lock_path = BuildLocalStreamLockPath(*store_, root);
    ASSERT_FALSE(lock_path.empty());
    // ProduceGenerations has finished and released the fixture's lock file.
    // Replace it only in this private test directory to force EISDIR.
    ASSERT_TRUE(std::filesystem::is_regular_file(lock_path));
    ASSERT_TRUE(std::filesystem::remove(lock_path));
    ASSERT_TRUE(std::filesystem::create_directory(lock_path));
    deleted = 99;
    EXPECT_EQ(
        ErrorCode::UNAVAILABLE_IN_CURRENT_MODE,
        MakeGc(kSourceA, root).RunPerStream(*lease, MakeOpts(10), deleted));
    EXPECT_EQ(0u, deleted);
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    EXPECT_EQ(4u, ListCandidateDirs(*store_, root).size());
    EXPECT_TRUE(std::filesystem::exists(lock_path));

    // Cleanup test directory so TearDown or next run sees clean state.
    std::filesystem::remove(lock_path);
    EXPECT_TRUE(std::filesystem::exists(lock_path) == false);
}

TEST_F(StreamSnapshotGcTest,
       ProviderSharedFlockBlocksConcurrentGcUntilReadDone) {
    const auto ids = ProduceGenerations(kSourceA, 3, false);
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, kSourceA);
    const std::string lock_path = BuildLocalStreamLockPath(*local_store_, root);
    ASSERT_FALSE(lock_path.empty());

    std::mutex cv_mu;
    std::condition_variable cv;
    bool in_chunk_download = false;
    bool allow_continue = false;

    store_->SetDownloadHook([&](const std::string& key) {
        if (key.find("/objects/") == std::string::npos) return;
        std::unique_lock<std::mutex> lock(cv_mu);
        if (in_chunk_download) return;
        in_chunk_download = true;
        cv.notify_all();
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return allow_continue; });
    });

    // Provider configured with lock path but WITHOUT version_guard: proves
    // flock alone protects its snapshot read from concurrent GC.
    BatchOpLogSnapshotProvider provider(kCluster, backend_, *store_, root,
                                        kSourceA, nullptr, lock_path);
    StandbyMetadataStore meta;
    StandbySegmentRegistry reg;
    tl::expected<BatchOpLogSnapshotRestoreResult, ErrorCode> result =
        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    std::thread reader([&] { result = provider.RestoreBaseline(meta, reg); });

    {
        std::unique_lock<std::mutex> lock(cv_mu);
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return in_chunk_download; });
    }
    // Concurrent GC uses a completely separate guard and GC instance.
    auto other_guard = std::make_shared<SnapshotVersionGuard>();
    PerStreamSnapshotGcOptions opts;
    opts.max_prefixes_per_round = 10;
    opts.version_guard = other_guard;
    auto lease = NewHeldLease(kSourceA, "980");
    size_t deleted = 99;
    const ErrorCode gc_err =
        MakeGc(kSourceA, root).RunPerStream(*lease, opts, deleted);
    {
        std::lock_guard<std::mutex> lock(cv_mu);
        allow_continue = true;
    }
    cv.notify_all();
    reader.join();
    store_->SetDownloadHook(nullptr);

    EXPECT_EQ(ErrorCode::OK, gc_err);
    EXPECT_EQ(0u, deleted);  // kernel flock blocked GC: nothing deleted
    EXPECT_TRUE(store_->deleted_prefixes().empty());
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(result->from_snapshot);
}

}  // namespace mooncake::test
