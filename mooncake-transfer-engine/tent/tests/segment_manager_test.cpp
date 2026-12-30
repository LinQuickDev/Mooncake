// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Regression tests for issue #2477: concurrent registerLocalMemory /
// unregisterLocalMemory racing with lock-free readers of the local
// SegmentDesc. The local desc is published as immutable copy-on-write
// snapshots; these tests assert the snapshot semantics (readers never
// observe torn or unsorted buffer lists) and, when built with
// -fsanitize=thread, additionally prove the absence of data races between
// SegmentTracker writers and getLocal() / getLocalDumpedJson() readers.
// A port of ConcurrentWritersVsSnapshotReaders to the pre-fix in-place
// mutation API fails its invariants on stock builds and reports data races
// under TSAN.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/runtime/segment_tracker.h"

namespace mooncake {
namespace tent {

struct SegmentManagerTestPeer {
    static void expire(SegmentManager& manager) {
        manager.tl_remote_cache_.get().last_refresh -= std::chrono::hours(2);
    }

    static void timeout(SegmentManager& manager) {
        manager.tl_remote_cache_.get().refresh_deadline -=
            std::chrono::hours(1);
    }

    static auto result(SegmentManager& manager, SegmentID id) {
        return manager.tl_remote_cache_.get().id_to_desc_map.at(id).refresh;
    }

    static void exceedQueueCapacity(SegmentManager& manager, SegmentID id) {
        auto& entries = manager.tl_remote_cache_.get().id_to_desc_map;
        const auto entry = entries.at(id);
        for (SegmentID offset = 1; offset <= 4096; ++offset)
            entries.emplace(id + offset, entry);
    }
};

namespace {

// Each fetch produces a distinguishable snapshot. Only the second fetch of
// "slow" blocks, so a forced refetch can overtake the suspended TTL refresh.
class RefreshRegistry final : public SegmentRegistry {
   public:
    Status getSegmentDesc(SegmentDescRef& desc,
                          const std::string& name) override {
        std::unique_lock lock(mu_);
        int call = ++calls_[name];
        cv_.notify_all();
        if (call == 2) {
            if (name == "missing") return Status::InvalidEntry(name);
            if (name == "malformed") throw std::runtime_error("bad metadata");
            if (name == "slow" && !cv_.wait_for(lock, std::chrono::seconds(5),
                                                [&] { return released_; })) {
                return Status::MetadataError("test wait timed out");
            }
        }
        desc = std::make_shared<SegmentDesc>();
        desc->name = name;
        desc->type = SegmentType::Memory;
        desc->machine_id = std::to_string(call);
        return Status::OK();
    }

    Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }
    Status deleteSegmentDesc(const std::string&) override {
        return Status::OK();
    }

    bool waitForSlowFetch() {
        std::unique_lock lock(mu_);
        return cv_.wait_for(lock, std::chrono::seconds(2),
                            [&] { return calls_["slow"] >= 2; });
    }

    int calls(const std::string& name) {
        std::lock_guard lock(mu_);
        return calls_[name];
    }

    void release() {
        std::lock_guard lock(mu_);
        released_ = true;
        cv_.notify_all();
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::unordered_map<std::string, int> calls_;
    bool released_ = false;
};

class RemoteRefreshTest : public ::testing::Test {
   protected:
    void SetUp() override {
        auto fake = std::make_unique<RefreshRegistry>();
        registry = fake.get();
        manager = std::make_unique<SegmentManager>(std::move(fake));
        slow = open("slow");
    }
    void TearDown() override { registry->release(); }

    SegmentID open(const std::string& name) {
        SegmentID id{};
        EXPECT_TRUE(manager->openRemote(id, name).ok());
        return id;
    }

    SegmentDescRef read(SegmentID id) {
        SegmentDescRef desc;
        EXPECT_TRUE(manager->getRemoteCached(desc, id).ok());
        return desc;
    }

    auto startSlowRefresh() {
        old = read(slow);
        SegmentManagerTestPeer::expire(*manager);
        EXPECT_EQ(read(slow), old);
        EXPECT_TRUE(registry->waitForSlowFetch());
        return SegmentManagerTestPeer::result(*manager, slow);
    }

    // Poll the publication flag, never the lookup path: a lookup could itself
    // submit another batch or mask an eviction by loading synchronously.
    template <class Result>
    static bool ready(const Result& result) {
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (result && !result->ready.load(std::memory_order_acquire)) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return result != nullptr;
    }

    std::unique_ptr<SegmentManager> manager;
    RefreshRegistry* registry{};
    SegmentID slow{};
    SegmentDescRef old;
};

TEST_F(RemoteRefreshTest,
       OneBatchRefreshesWholeTableAndPublishesIndependently) {
    auto fast = open("fast");
    auto extra = open("extra");
    auto original = read(fast);
    auto pending = startSlowRefresh();
    for (int i = 0; i < 10; ++i) EXPECT_EQ(read(slow), old);
    EXPECT_EQ(SegmentManagerTestPeer::result(*manager, slow), pending);
    ASSERT_TRUE(ready(SegmentManagerTestPeer::result(*manager, fast)));
    EXPECT_NE(read(fast), original);
    EXPECT_EQ(registry->calls("fast"), 2);
    auto added = read(extra);
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_NE(read(slow), old);
    EXPECT_EQ(registry->calls("slow"), 2);
    EXPECT_EQ(read(extra), added);
    EXPECT_EQ(registry->calls("extra"), 1);
    ASSERT_TRUE(old);
    EXPECT_EQ(old->machine_id, "1");
}

TEST_F(RemoteRefreshTest, ErrorAndExceptionEvictOnlyTheFailedEntries) {
    auto missing = open("missing");
    auto malformed = open("malformed");
    read(missing);
    read(malformed);
    startSlowRefresh();
    for (auto id : {missing, malformed}) {
        ASSERT_TRUE(ready(SegmentManagerTestPeer::result(*manager, id)));
        auto recovered = read(id);
        ASSERT_TRUE(recovered);
        EXPECT_EQ(recovered->machine_id, "3");
        EXPECT_EQ(read(id), recovered);
    }
    EXPECT_EQ(read(slow), old);
}

TEST_F(RemoteRefreshTest, ExplicitRetrySupersedesInFlightResult) {
    auto pending = startSlowRefresh();
    SegmentDescRef newer;
    ASSERT_TRUE(manager
                    ->withCachedSegment(
                        slow, newer,
                        [&](SegmentDesc* desc) {
                            return desc == old.get()
                                       ? Status::NeedsRefreshCache("stale")
                                       : Status::OK();
                        })
                    .ok());
    EXPECT_NE(newer, old);
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_EQ(read(slow), newer);
    EXPECT_EQ(registry->calls("slow"), 3);
}

TEST_F(RemoteRefreshTest, VersionChangeRejectsLateResult) {
    auto pending = startSlowRefresh();
    ASSERT_TRUE(manager->invalidateAllCacheForRemote("slow").ok());
    auto newer = read(slow);
    EXPECT_NE(newer, old);
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_EQ(read(slow), newer);
}

TEST_F(RemoteRefreshTest, CloseCannotResurrectOldHandle) {
    auto pending = startSlowRefresh();
    ASSERT_TRUE(manager->closeRemote(slow).ok());
    registry->release();
    ASSERT_TRUE(ready(pending));
    SegmentDescRef desc;
    EXPECT_FALSE(manager->getRemoteCached(desc, slow).ok());
    EXPECT_NE(open("slow"), slow);
}

TEST_F(RemoteRefreshTest, TimedOutRefreshCannotReplaceNewerLoad) {
    auto pending = startSlowRefresh();
    SegmentManagerTestPeer::timeout(*manager);
    auto newer = read(slow);
    EXPECT_NE(newer, old);
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_EQ(read(slow), newer);
    EXPECT_EQ(registry->calls("slow"), 3);
}

TEST_F(RemoteRefreshTest, SubmittingThreadCanExitDuringRefresh) {
    std::thread owner([&] { startSlowRefresh(); });
    owner.join();
    registry->release();
    auto fresh = read(slow);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->machine_id, "3");
}

TEST_F(RemoteRefreshTest, RejectedBatchFallsBackToSynchronousLookup) {
    auto fast = open("fast");
    auto first = read(fast);
    SegmentManagerTestPeer::exceedQueueCapacity(*manager, fast);
    SegmentManagerTestPeer::expire(*manager);
    auto second = read(fast);
    ASSERT_TRUE(second);
    EXPECT_NE(second, first);
    EXPECT_EQ(second->machine_id, "2");
    EXPECT_FALSE(SegmentManagerTestPeer::result(*manager, fast));
    EXPECT_EQ(read(fast), second);
}

TEST_F(RemoteRefreshTest, FailedColdEntryIsNotRenewedOnNextExpiry) {
    auto missing = open("missing");
    read(missing);
    auto pending = startSlowRefresh();
    ASSERT_TRUE(ready(SegmentManagerTestPeer::result(*manager, missing)));
    registry->release();
    ASSERT_TRUE(ready(pending));
    // No lookup of "missing" between rounds: the next expiry must consume
    // its previous failure before taking a new snapshot of the table.
    SegmentManagerTestPeer::expire(*manager);
    read(slow);
    auto fresh = read(missing);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->machine_id, "3");
    EXPECT_FALSE(SegmentManagerTestPeer::result(*manager, missing));
}

std::unique_ptr<SegmentManager> makeManager() {
    // No registry: these tests never touch remote segments or
    // synchronizeLocal().
    auto manager = std::make_unique<SegmentManager>(nullptr);
    EXPECT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        desc.name = "local_test_segment";
                        desc.type = SegmentType::Memory;
                        desc.machine_id = "test_machine";
                        return Status::OK();
                    })
                    .ok());
    return manager;
}

// Location derived from the buffer address; readers use it to detect
// partially-constructed or torn BufferDesc entries.
std::string locationFor(uint64_t addr) {
    return "cpu:" + std::to_string(addr % 4096);
}

BufferDesc makeBuffer(uint64_t addr, uint64_t length) {
    BufferDesc desc;
    desc.addr = addr;
    desc.length = length;
    desc.location = locationFor(addr);
    desc.ref_count = 1;
    return desc;
}

const std::vector<BufferDesc>& buffersOf(const SegmentDescRef& snapshot) {
    return std::get<MemorySegmentDesc>(snapshot->detail).buffers;
}

}  // namespace

TEST(SegmentManagerTest, UpdateLocalPublishesImmutableSnapshots) {
    auto manager = makeManager();
    auto before = manager->getLocal();
    ASSERT_EQ(before->name, "local_test_segment");
    ASSERT_TRUE(buffersOf(before).empty());

    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& detail = std::get<MemorySegmentDesc>(desc.detail);
                        detail.buffers.push_back(makeBuffer(0x1000, 0x1000));
                        return Status::OK();
                    })
                    .ok());

    // The old snapshot is untouched; the new snapshot sees the mutation.
    EXPECT_TRUE(buffersOf(before).empty());
    auto after = manager->getLocal();
    ASSERT_EQ(buffersOf(after).size(), 1u);
    EXPECT_EQ(buffersOf(after)[0].addr, 0x1000u);
    EXPECT_NE(before.get(), after.get());
}

TEST(SegmentManagerTest, UpdateLocalFailureDoesNotPublish) {
    auto manager = makeManager();
    auto before = manager->getLocal();
    auto status = manager->updateLocal([](SegmentDesc& desc) -> Status {
        desc.name = "must_not_be_published";
        return Status::InvalidArgument("injected failure");
    });
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(manager->getLocal().get(), before.get());
    EXPECT_EQ(manager->getLocal()->name, "local_test_segment");
}

TEST(SegmentManagerTest, JsonCacheInvalidatedOnPublication) {
    auto manager = makeManager();
    auto dump1 = manager->getLocalDumpedJson();
    auto dump2 = manager->getLocalDumpedJson();
    EXPECT_EQ(dump1.get(), dump2.get());  // served from cache

    ASSERT_TRUE(manager
                    ->updateLocal([](SegmentDesc& desc) -> Status {
                        auto& detail = std::get<MemorySegmentDesc>(desc.detail);
                        detail.buffers.push_back(makeBuffer(0x2000, 0x1000));
                        return Status::OK();
                    })
                    .ok());

    auto dump3 = manager->getLocalDumpedJson();
    EXPECT_NE(*dump1, *dump3);
    EXPECT_NE(dump3->find("8192"), std::string::npos);  // 0x2000 serialized
}

TEST(SegmentTrackerTest, RefCountedAddRemove) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto noop = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{makeBuffer(0x10000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(first, noop).ok());
    std::vector<BufferDesc> second{makeBuffer(0x10000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(second, noop).ok());

    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(0x10000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);  // still referenced
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);

    ASSERT_TRUE(tracker.remove(0x10000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, AddInBatchCoalescesDuplicateNewRanges) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto buffer = makeBuffer(0x18000, 0x1000);
    std::vector<BufferDesc> descriptors{buffer, buffer};
    int add_callbacks = 0;
    size_t callback_desc_count = 0;
    int callback_ref_count = 0;
    auto status = tracker.addInBatch(
        descriptors, [&](std::vector<BufferDesc>& new_descs) -> Status {
            add_callbacks++;
            callback_desc_count = new_descs.size();
            if (new_descs.size() == 1) {
                callback_ref_count = new_descs.front().ref_count;
            }
            return Status::OK();
        });

    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(add_callbacks, 1);
    EXPECT_EQ(callback_desc_count, 1u);
    EXPECT_EQ(callback_ref_count, 2);

    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, buffer.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].length, buffer.length);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 0);
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    ASSERT_TRUE(tracker.remove(buffer.addr, buffer.length, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest,
     AddInBatchCoalescesNewDuplicatesAlongsideExistingRange) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto existing = makeBuffer(0x19000, 0x1000);
    auto new_buffer = makeBuffer(0x1a000, 0x1000);
    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{existing};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());

    const auto failure = Status::InternalError("injected transport failure");
    std::vector<BufferDesc> failed_batch{existing, new_buffer, new_buffer};
    auto failed_status = tracker.addInBatch(
        failed_batch, [&](std::vector<BufferDesc>& new_descs) -> Status {
            EXPECT_EQ(new_descs.size(), 1u);
            if (new_descs.size() == 1) {
                EXPECT_EQ(new_descs.front().addr, new_buffer.addr);
                EXPECT_EQ(new_descs.front().ref_count, 2);
            }
            return failure;
        });
    EXPECT_EQ(failed_status.code(), failure.code());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, existing.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);

    std::vector<BufferDesc> successful_batch{existing, new_buffer, new_buffer};
    auto status = tracker.addInBatch(
        successful_batch, [&](std::vector<BufferDesc>& new_descs) -> Status {
            EXPECT_EQ(new_descs.size(), 1u);
            if (new_descs.size() == 1) {
                EXPECT_EQ(new_descs.front().addr, new_buffer.addr);
                EXPECT_EQ(new_descs.front().ref_count, 2);
            }
            return Status::OK();
        });
    ASSERT_TRUE(status.ok()) << status.ToString();

    snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 2u);
    EXPECT_EQ(buffersOf(snapshot)[0].addr, existing.addr);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 2);
    EXPECT_EQ(buffersOf(snapshot)[1].addr, new_buffer.addr);
    EXPECT_EQ(buffersOf(snapshot)[1].ref_count, 2);
}

TEST(SegmentTrackerTest, AddInBatchCallbackFailureRollsBackRefCounts) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{makeBuffer(0x20000, 0x1000)};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());
    ASSERT_EQ(buffersOf(manager->getLocal())[0].ref_count, 1);

    // A duplicate registration whose transport callback fails must not leave
    // the ref-count bumped, or the buffer could never be deregistered.
    auto fail = [](std::vector<BufferDesc>&) -> Status {
        return Status::InternalError("injected transport failure");
    };
    std::vector<BufferDesc> dup{makeBuffer(0x20000, 0x1000)};
    EXPECT_FALSE(tracker.addInBatch(dup, fail).ok());
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    EXPECT_EQ(buffersOf(manager->getLocal())[0].ref_count, 1);

    int remove_callbacks = 0;
    auto on_remove = [&](BufferDesc&) -> Status {
        remove_callbacks++;
        return Status::OK();
    };
    ASSERT_TRUE(tracker.remove(0x20000, 0x1000, on_remove).ok());
    EXPECT_EQ(remove_callbacks, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, FailedBatchHandsOffLastReferenceOutsideWriterLock) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x30000, 0x1000);
    buffer.transports = {HP_TCP};
    buffer.transport_attrs[HP_TCP] = "old-registration";
    buffer.lkey = {7};
    auto ok = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };
    std::vector<BufferDesc> first{buffer};
    ASSERT_TRUE(tracker.addInBatch(first, ok).ok());

    int owner_removals = 0;
    int rollback_removals = 0;
    const auto failure = Status::InternalError("injected transport failure");
    // Both duplicate pins must be released; only the last one hands off.
    std::vector<BufferDesc> duplicates{buffer, buffer};
    auto status = tracker.addInBatch(
        duplicates,
        [&](std::vector<BufferDesc>&) -> Status {
            EXPECT_TRUE(tracker
                            .remove(buffer.addr, buffer.length,
                                    [&](BufferDesc&) -> Status {
                                        owner_removals++;
                                        return Status::OK();
                                    })
                            .ok());
            EXPECT_EQ(owner_removals, 0);
            return failure;
        },
        [&](BufferDesc& removed) {
            rollback_removals++;
            EXPECT_EQ(removed.addr, buffer.addr);
            EXPECT_EQ(removed.length, buffer.length);
            EXPECT_EQ(removed.location, buffer.location);
            EXPECT_EQ(removed.transports, buffer.transports);
            EXPECT_EQ(removed.transport_attrs, buffer.transport_attrs);
            EXPECT_EQ(removed.lkey, buffer.lkey);
            EXPECT_EQ(removed.ref_count, 0);
            EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
            // A writer can publish from the callback: the lock is released.
            EXPECT_TRUE(manager
                            ->updateLocal([](SegmentDesc& desc) -> Status {
                                desc.name = "cleanup_callback";
                                return Status::OK();
                            })
                            .ok());
            return Status::OK();
        });
    EXPECT_EQ(status.code(), failure.code());
    EXPECT_EQ(status.message(), failure.message());
    EXPECT_EQ(rollback_removals, 1);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
    EXPECT_EQ(manager->getLocal()->name, "cleanup_callback");
}

TEST(SegmentTrackerTest,
     FailedRemovalPreservesRemainingTransportsAndReference) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x40000, 0x1000);
    buffer.transports = {TCP, MLU};
    std::vector<BufferDesc> descriptors{buffer};
    ASSERT_TRUE(
        tracker.addInBatch(descriptors, [](auto&) { return Status::OK(); })
            .ok());
    EXPECT_FALSE(tracker
                     .remove(buffer.addr, buffer.length,
                             [](BufferDesc& desc) {
                                 desc.transports = {MLU};
                                 return Status::InternalError(
                                     "injected drain failure");
                             })
                     .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_EQ(buffersOf(snapshot)[0].transports,
              std::vector<TransportType>{MLU});
    EXPECT_TRUE(tracker
                    .remove(buffer.addr, buffer.length,
                            [](BufferDesc& desc) {
                                EXPECT_EQ(desc.transports,
                                          std::vector<TransportType>{MLU});
                                return Status::OK();
                            })
                    .ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

TEST(SegmentTrackerTest, FailedBatchRollbackRetainsFailedRemoval) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);
    auto buffer = makeBuffer(0x50000, 0x1000);
    auto ok = [](auto&) { return Status::OK(); };
    std::vector<BufferDesc> descriptors{buffer};
    ASSERT_TRUE(tracker.addInBatch(descriptors, ok).ok());
    std::vector<BufferDesc> duplicate{buffer};
    EXPECT_FALSE(
        tracker
            .addInBatch(
                duplicate,
                [&](auto&) {
                    EXPECT_TRUE(
                        tracker.remove(buffer.addr, buffer.length, ok).ok());
                    return Status::InternalError(
                        "injected registration failure");
                },
                [](BufferDesc&) {
                    return Status::InternalError("injected drain failure");
                })
            .ok());
    auto snapshot = manager->getLocal();
    ASSERT_EQ(buffersOf(snapshot).size(), 1u);
    EXPECT_EQ(buffersOf(snapshot)[0].ref_count, 1);
    EXPECT_TRUE(tracker.remove(buffer.addr, buffer.length, ok).ok());
}

TEST(SegmentTrackerTest, AddProbesRealMemoryAndRefCounts) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    constexpr size_t kSize = 1 << 20;
    void* mem = malloc(kSize);
    ASSERT_NE(mem, nullptr);
    auto base = reinterpret_cast<uint64_t>(mem);

    int add_callbacks = 0;
    auto on_add = [&](BufferDesc& desc) -> Status {
        add_callbacks++;
        EXPECT_EQ(desc.addr, base);
        EXPECT_FALSE(desc.location.empty());  // NUMA probe ran
        return Status::OK();
    };
    ASSERT_TRUE(tracker.add(base, kSize, on_add).ok());
    EXPECT_EQ(add_callbacks, 1);
    // Re-adding the same range takes the ref-count fast path: no new probe.
    ASSERT_TRUE(tracker.add(base, kSize, on_add).ok());
    EXPECT_EQ(add_callbacks, 1);
    ASSERT_EQ(buffersOf(manager->getLocal()).size(), 1u);
    EXPECT_EQ(buffersOf(manager->getLocal())[0].ref_count, 2);

    auto noop = [](BufferDesc&) -> Status { return Status::OK(); };
    ASSERT_TRUE(tracker.remove(base, kSize, noop).ok());
    ASSERT_TRUE(tracker.remove(base, kSize, noop).ok());
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
    free(mem);
}

// The actual #2477 regression: register/unregister churn concurrent with
// lock-free snapshot readers. With in-place mutation this is a data race on
// MemorySegmentDesc::buffers (vector push_back/erase/sort vs. iteration):
// ThreadSanitizer reports it and the location invariant below can observe
// partially-constructed entries. With copy-on-write snapshots every reader
// observes a fully-consistent (possibly stale) buffer list.
TEST(SegmentTrackerTest, ConcurrentWritersVsSnapshotReaders) {
    auto manager = makeManager();
    SegmentTracker tracker(*manager);

    constexpr int kWriters = 4;
    constexpr int kReaders = 4;
    constexpr int kIterations = 300;
    constexpr int kBuffersPerBatch = 8;
    constexpr uint64_t kLength = 0x1000;

    std::atomic<bool> done{false};
    std::atomic<int> failures{0};

    auto noop = [](std::vector<BufferDesc>&) -> Status { return Status::OK(); };

    std::vector<std::thread> writers;
    writers.reserve(kWriters);
    for (int w = 0; w < kWriters; ++w) {
        writers.emplace_back([&, w] {
            // Writers 0 and 1 share an address range so ref-count bumps,
            // duplicate-registration races and erase-vs-bump interleavings
            // are exercised concurrently, not just disjoint inserts.
            const uint64_t base = (w < 2 ? 1 : w + 1) * 0x100000000ULL;
            for (int iter = 0; iter < kIterations; ++iter) {
                std::vector<BufferDesc> batch;
                batch.reserve(kBuffersPerBatch);
                for (int i = 0; i < kBuffersPerBatch; ++i) {
                    batch.push_back(
                        makeBuffer(base + i * kLength * 2, kLength));
                }
                if (!tracker.addInBatch(batch, noop).ok()) failures++;
                for (int i = 0; i < kBuffersPerBatch; ++i) {
                    auto on_remove = [](BufferDesc&) -> Status {
                        return Status::OK();
                    };
                    if (!tracker
                             .remove(base + i * kLength * 2, kLength, on_remove)
                             .ok())
                        failures++;
                }
            }
        });
    }

    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&, r] {
            uint64_t rounds = 0;
            while (!done.load(std::memory_order_acquire)) {
                auto snapshot = manager->getLocal();
                const auto& buffers = buffersOf(snapshot);
                uint64_t prev_addr = 0;
                for (const auto& buf : buffers) {
                    // Entries must be fully constructed and sorted; a torn
                    // read of an in-place mutated vector violates these.
                    if (buf.length != kLength ||
                        buf.location != locationFor(buf.addr) ||
                        buf.addr < prev_addr) {
                        failures++;
                    }
                    prev_addr = buf.addr;
                }
                // Exercise findBuffer() through the snapshot as transports
                // do, and the JSON dump path peers hit via GetSegmentDesc.
                snapshot->findBuffer(0x100000000ULL, kLength);
                if (rounds++ % 64 == 0) {
                    auto dump = manager->getLocalDumpedJson();
                    if (!dump || dump->empty()) failures++;
                }
            }
        });
    }

    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();

    EXPECT_EQ(failures.load(), 0);
    EXPECT_TRUE(buffersOf(manager->getLocal()).empty());
}

}  // namespace tent
}  // namespace mooncake
