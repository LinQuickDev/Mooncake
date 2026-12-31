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
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <ctime>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/runtime/segment_tracker.h"

namespace mooncake {
namespace tent {

struct SegmentManagerTestPeer {
    static auto stats(SegmentManager& manager) {
        return manager.refreshStats();
    }

    static void installHooks(SegmentManager& manager, std::atomic<int>& now_ms,
                             std::atomic<int>& subscriptions,
                             std::shared_future<void> unblock = {}) {
        manager.refresh_now_ = [start = SegmentManager::Clock::now(), &now_ms] {
            return start + std::chrono::milliseconds(now_ms.load());
        };
        manager.refresh_subscribe_ = [&subscriptions,
                                      unblock](const SegmentDescRef& d) {
            ++subscriptions;
            if (unblock.valid()) unblock.wait_for(std::chrono::seconds(5));
            if (d->name == "subscribe_error" && d->machine_id == "3")
                throw std::runtime_error("failed to subscribe");
        };
    }

    static void expire(SegmentManager& manager) {
        manager.tl_remote_cache_.get().last_refresh -= std::chrono::hours(2);
    }

    static auto result(SegmentManager& manager, SegmentID id) {
        return manager.tl_remote_cache_.get().id_to_desc_map.at(id).refresh;
    }

    static void exceedQueueCapacity(SegmentManager& manager, SegmentID id,
                                    SegmentID extra = 4096) {
        auto& entries = manager.tl_remote_cache_.get().id_to_desc_map;
        const auto entry = entries.at(id);
        for (SegmentID offset = 1; offset <= extra; ++offset)
            entries.emplace(id + offset, entry);
    }
};

namespace {

// Give each fetch a distinct snapshot. Block a selected call per peer so
// foreground cold loads and forced retries can run past a suspended refresh.
class RefreshRegistry final : public SegmentRegistry {
   public:
    Status getSegmentDesc(SegmentDescRef& desc,
                          const std::string& name) override {
        std::unique_lock lock(mu_);
        int call = ++calls_[name];
        cv_.notify_all();
        const bool blocked = call == block_on_call_ &&
                             (blocked_peer_.empty() || blocked_peer_ == name);
        if ((blocked || (name == "slow" && call == 2)) &&
            !cv_.wait_for(lock, std::chrono::seconds(5),
                          [&] { return released_; })) {
            return Status::MetadataError("test wait timed out");
        }
        if (call == 2) {
            if (name == "missing") return Status::InvalidEntry(name);
            if (name == "malformed") throw std::runtime_error("bad metadata");
        }
        if (call == 3) {
            if (name == "get_error") return Status::InvalidEntry(name);
            if (name == "exception") throw std::runtime_error("bad metadata");
            if (name == "empty") return Status::OK();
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

    void blockOnCall(int call, const std::string& peer = {}) {
        std::lock_guard lock(mu_);
        block_on_call_ = call;
        blocked_peer_ = peer;
        released_ = false;
    }

    bool waitForFetch(const std::string& name, int call) {
        std::unique_lock lock(mu_);
        return cv_.wait_for(lock, std::chrono::seconds(2),
                            [&] { return calls_[name] >= call; });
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
    int block_on_call_ = 0;
    std::string blocked_peer_;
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
    void TearDown() override {
        if (manager) registry->release();
    }

    void installHooks() {
        SegmentManagerTestPeer::installHooks(*manager, now_ms, subscriptions);
    }
    auto stats() { return SegmentManagerTestPeer::stats(*manager); }
    auto slot(SegmentID id) {
        return SegmentManagerTestPeer::result(*manager, id);
    }
    SegmentDescRef expireAndRead(SegmentID id) {
        SegmentManagerTestPeer::expire(*manager);
        return read(id);
    }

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
        EXPECT_TRUE(registry->waitForFetch("slow", 2));
        return SegmentManagerTestPeer::result(*manager, slow);
    }

    template <class Predicate>
    static bool waitFor(Predicate done) {
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!done()) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    // Poll the publication flag, never the lookup path: a lookup could itself
    // submit another batch or mask an eviction by loading synchronously.
    template <class Result>
    static bool ready(const Result& result) {
        if (!result) return false;
        return waitFor(
            [&] { return result->ready.load(std::memory_order_acquire); });
    }

    // A fast result may already be consumed by the triggering lookup.
    SegmentDescRef consume(SegmentID id) {
        if (auto result = slot(id)) EXPECT_TRUE(ready(result));
        return read(id);
    }

    std::atomic<int> now_ms{0};
    std::atomic<int> subscriptions{0};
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
    installHooks();
    auto pending = startSlowRefresh();
    now_ms = 10000;
    auto newer = read(slow);
    EXPECT_NE(newer, old);
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_FALSE(pending->desc);
    EXPECT_EQ(stats().table_size, 0);
    EXPECT_EQ(stats().wait_expired_total, 1);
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
    ASSERT_TRUE(waitFor([&] { return stats().inflight_flights == 0; }));
    EXPECT_EQ(stats().table_size, 0);
    EXPECT_EQ(stats().waiters_accepted_total, 0);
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

TEST_F(RemoteRefreshTest, CoalescesQueuedRunningAndJustCompletedFlights) {
    installHooks();
    constexpr int readers = 14, peers = 16;
    std::vector<SegmentID> ids;
    for (int p = 0; p < peers; ++p) ids.push_back(open(std::to_string(p)));
    registry->blockOnCall(readers + 1);
    std::barrier gate(readers);
    std::vector<std::vector<SegmentDescRef>> snapshots(readers);
    std::vector<std::thread> threads;
    for (int i = 0; i < readers; ++i) {
        threads.emplace_back([&, i] {
            auto& row = snapshots[i];
            for (auto id : ids) row.push_back(read(id));
            gate.arrive_and_wait();
            EXPECT_EQ(expireAndRead(ids.front()), row.front());
            gate.arrive_and_wait();
            if (i == 0) registry->release();
            for (int p = 0; p < peers; ++p) row[p] = consume(ids[p]);
            gate.arrive_and_wait();

            // Only one table starts the second round. Every other table
            // expires just inside the reuse window for all 16 handles.
            if (i == 0) {
                auto first = stats();
                EXPECT_EQ(first.coalesced_waiters_total, 208);
                EXPECT_EQ(first.waiters_accepted_total, 224);
                EXPECT_EQ(first.results_consumed_total, 224);
                EXPECT_EQ(first.table_size, peers);
                EXPECT_EQ(first.waiters, 0);
                for (int j = 1; j < readers; ++j) EXPECT_EQ(row, snapshots[j]);
                now_ms = 1000;
                expireAndRead(ids.front());
                for (int p = 0; p < peers; ++p) row[p] = consume(ids[p]);
                now_ms = 1999;
            }
            gate.arrive_and_wait();
            if (i != 0) {
                SegmentManagerTestPeer::expire(*manager);
                for (int p = 0; p < peers; ++p) {
                    EXPECT_EQ(read(ids[p]), snapshots[0][p]);
                    EXPECT_FALSE(slot(ids[p]));
                }
            }
        });
    }
    for (auto& thread : threads) thread.join();
    auto s = stats();
    EXPECT_EQ(s.requested_waiters_total, 448);
    EXPECT_EQ(s.adopted_waiters_total, 208);
    EXPECT_EQ(s.submitted_flights_total, 32);
    EXPECT_EQ(s.queries_total, 32);
    EXPECT_EQ(s.subscriptions_total, 32);
    EXPECT_EQ(s.sync_queries_total, readers * peers);
    EXPECT_EQ(subscriptions.load(), 32);
    EXPECT_EQ(s.results_consumed_total, 240);
    EXPECT_EQ(s.pruned_flights_total, peers);
    EXPECT_EQ(s.completed_flights, peers);
    EXPECT_EQ(s.table_size, peers);
    EXPECT_EQ(s.waiters, 0);
    for (int p = 0; p < peers; ++p)
        EXPECT_EQ(registry->calls(std::to_string(p)), readers + 2);
}

TEST_F(RemoteRefreshTest, ColdLoadDoesNotJoinOrAdoptAnOlderFlight) {
    installHooks();
    auto pending = startSlowRefresh();
    std::promise<void> loaded, published;
    auto wait_for_publish = published.get_future();
    auto wait_for_load = loaded.get_future();
    std::thread other([&] {
        auto newer = read(slow);
        loaded.set_value();
        wait_for_publish.wait();
        ASSERT_TRUE(newer);
        EXPECT_EQ(newer->machine_id, "3");
        EXPECT_EQ(expireAndRead(slow), newer);
        EXPECT_FALSE(slot(slow));
    });
    wait_for_load.wait();
    registry->release();
    EXPECT_TRUE(ready(pending));
    published.set_value();
    other.join();
    EXPECT_EQ(stats().adopted_waiters_total, 0);
    EXPECT_EQ(stats().submitted_flights_total, 1);
    EXPECT_EQ(registry->calls("slow"), 3);
}

TEST_F(RemoteRefreshTest, ColdLoadIgnoresUnrelatedMappingChanges) {
    auto id = open("target");
    registry->blockOnCall(1, "target");
    SegmentDescRef result;
    std::thread client([&] { result = read(id); });
    EXPECT_TRUE(registry->waitForFetch("target", 1));
    auto unrelated = open("other");
    EXPECT_TRUE(manager->closeRemote(unrelated).ok());
    registry->release();
    client.join();
    ASSERT_TRUE(result);
    EXPECT_EQ(registry->calls("target"), 1);
    EXPECT_EQ(stats().table_size, 0);
}

TEST_F(RemoteRefreshTest, RemoteUpdateDuringColdLoadTakesEffectOnNextLookup) {
    auto id = open("target");
    registry->blockOnCall(1, "target");
    std::thread notifier([&] {
        EXPECT_TRUE(registry->waitForFetch("target", 1));
        EXPECT_TRUE(manager->invalidateAllCacheForRemote("target").ok());
        registry->release();
    });
    auto first = read(id);
    notifier.join();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->machine_id, "1");
    EXPECT_EQ(registry->calls("target"), 1);
    EXPECT_EQ(stats().sync_queries_total, 1);

    // The same TLS table must notice the version change on its next lookup.
    auto second = read(id);
    ASSERT_TRUE(second);
    EXPECT_EQ(second->machine_id, "2");
    EXPECT_EQ(read(id), second);
    EXPECT_EQ(registry->calls("target"), 2);
    EXPECT_EQ(stats().sync_queries_total, 2);
    EXPECT_EQ(stats().table_size, 0);
}

TEST_F(RemoteRefreshTest, AdoptionDoesNotExtendWindowAndOtherPeersArePruned) {
    installHooks();
    auto a = open("a"), b = open("b");
    read(a);
    SegmentDescRef published;
    std::thread leader([&] {
        read(a);
        read(b);
        expireAndRead(a);
        published = consume(a);
        consume(b);
    });
    leader.join();
    ASSERT_EQ(stats().table_size, 2);
    now_ms = 999;
    EXPECT_EQ(expireAndRead(a), published);
    EXPECT_EQ(stats().adopted_waiters_total, 1);
    now_ms = 1000;
    EXPECT_EQ(read(a), published);
    EXPECT_EQ(stats().submitted_flights_total, 2);
    expireAndRead(a);
    EXPECT_NE(consume(a), published);
    EXPECT_EQ(stats().pruned_flights_total, 2);
    EXPECT_EQ(stats().table_size, 1);
    EXPECT_EQ(registry->calls("a"), 4);
    EXPECT_EQ(registry->calls("b"), 2);
}

TEST_F(RemoteRefreshTest, LeaderDeadlineDoesNotCancelLaterWaiter) {
    installHooks();
    auto id = open("peer");
    registry->blockOnCall(3);
    auto first = read(id);
    std::barrier gate(2);
    std::thread later([&] {
        auto second = read(id);
        gate.arrive_and_wait();
        gate.arrive_and_wait();
        now_ms = 3000;
        EXPECT_EQ(expireAndRead(id), second);
        now_ms = 11000;
        registry->release();
        auto fresh = consume(id);
        ASSERT_TRUE(fresh);
        EXPECT_EQ(fresh->machine_id, "3");
    });
    gate.arrive_and_wait();
    EXPECT_EQ(expireAndRead(id), first);
    EXPECT_TRUE(registry->waitForFetch("peer", 3));
    gate.arrive_and_wait();
    later.join();
    auto recovered = read(id);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->machine_id, "4");
    EXPECT_EQ(stats().waiters_discarded_total, 1);
    EXPECT_EQ(stats().waiters_accepted_total, 1);
    EXPECT_EQ(stats().queries_total, 1);
}

TEST_F(RemoteRefreshTest, FailureFansOutAndNeverBecomesReusable) {
    installHooks();
    std::vector<SegmentID> ids;
    for (auto name : {"get_error", "exception", "empty", "subscribe_error"})
        ids.push_back(open(name));
    registry->blockOnCall(3);
    std::barrier gate(2);
    auto client = [&] {
        for (auto id : ids) read(id);
        gate.arrive_and_wait();
        expireAndRead(ids.front());
        gate.arrive_and_wait();
        registry->release();
        for (auto id : ids) {
            auto pending = slot(id);
            ASSERT_TRUE(ready(pending));
            EXPECT_FALSE(pending->desc);
            auto fresh = read(id);
            ASSERT_TRUE(fresh);
            EXPECT_TRUE(fresh->machine_id == "4" || fresh->machine_id == "5");
        }
    };
    std::thread other(client);
    client();
    other.join();
    EXPECT_EQ(stats().failed_flights_total, 4);
    EXPECT_EQ(stats().waiters_discarded_total, 8);
    EXPECT_EQ(stats().table_size, 0);
    expireAndRead(ids.front());
    for (auto id : ids) {
        auto next = consume(id);
        ASSERT_TRUE(next);
        EXPECT_EQ(next->machine_id, "6");
    }
    EXPECT_EQ(stats().ok_flights_total, 4);
}

TEST_F(RemoteRefreshTest, InvalidatedWorkerCannotRemoveReplacementFlight) {
    installHooks();
    auto old_slot = startSlowRefresh();
    ASSERT_TRUE(manager->invalidateRemote(slow).ok());
    read(slow);
    expireAndRead(slow);
    auto replacement = consume(slow);
    ASSERT_TRUE(replacement);
    EXPECT_EQ(replacement->machine_id, "4");
    registry->release();
    ASSERT_TRUE(ready(old_slot));
    ASSERT_TRUE(waitFor([&] { return stats().inflight_flights == 0; }));
    EXPECT_FALSE(old_slot->desc);
    EXPECT_EQ(stats().completed_flights, 1);
    EXPECT_EQ(read(slow), replacement);
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(manager->closeRemote(slow).ok());
        EXPECT_EQ(stats().table_size, 0);
        slow = open("slow");
        read(slow);
        expireAndRead(slow);
        EXPECT_NE(consume(slow), replacement);
        EXPECT_EQ(stats().table_size, 1);
    }
}

TEST_F(RemoteRefreshTest, ExplicitInvalidationRejectsUnconsumedResult) {
    installHooks();
    auto pending = startSlowRefresh();
    registry->release();
    ASSERT_TRUE(ready(pending));
    ASSERT_TRUE(pending->desc);
    std::thread other(
        [&] { EXPECT_TRUE(manager->invalidateRemote(slow).ok()); });
    other.join();
    EXPECT_EQ(stats().table_size, 0);
    auto fresh = read(slow);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->machine_id, "3");
    EXPECT_EQ(stats().table_size, 0);
}

TEST_F(RemoteRefreshTest, AllWaitersExpiredCannotPublish) {
    installHooks();
    auto pending = startSlowRefresh();
    now_ms = 10000;
    registry->release();
    ASSERT_TRUE(ready(pending));
    EXPECT_FALSE(pending->desc);
    EXPECT_EQ(stats().table_size, 0);
    EXPECT_EQ(stats().skipped_flights_total, 1);
    EXPECT_EQ(subscriptions.load(), 0);
    auto fresh = read(slow);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->machine_id, "3");
}

TEST_F(RemoteRefreshTest, FullQueueStillAcceptsJoinOnlyBatch) {
    std::promise<void> release;
    auto unblock = release.get_future().share();
    SegmentManagerTestPeer::installHooks(*manager, now_ms, subscriptions,
                                         unblock);
    std::vector<SegmentID> active;
    for (int i = 0; i < 4; ++i) active.push_back(open(std::to_string(i)));
    auto filler = open("filler");
    auto first = read(active.front());
    std::thread owner([&] {
        for (auto id : active) read(id);
        expireAndRead(active.front());
        unblock.wait();
    });
    EXPECT_TRUE(waitFor([&] { return subscriptions.load() == 4; }));

    // All workers are parked. Fill only the pending queue, then cancel the
    // synthetic handles before releasing the workers.
    std::thread producer([&] {
        read(filler);
        SegmentManagerTestPeer::exceedQueueCapacity(*manager, filler, 4095);
        expireAndRead(filler);
        unblock.wait();
    });
    EXPECT_TRUE(waitFor([&] { return stats().queued_flights == 4096; }));
    EXPECT_EQ(expireAndRead(active.front()), first);
    EXPECT_EQ(stats().queued_flights, 4096);
    EXPECT_EQ(stats().coalesced_waiters_total, 1);
    EXPECT_EQ(stats().rejected_batches_total, 0);
    EXPECT_TRUE(manager->invalidateAllCacheForRemote("filler").ok());
    release.set_value();
    owner.join();
    producer.join();
    EXPECT_EQ(stats().cancelled_queued_total, 4096);
    EXPECT_EQ(stats().table_size, 0);
}

TEST_F(RemoteRefreshTest, RejectedMixedBatchLeavesNoExtraWaiters) {
    installHooks();
    auto id = open("peer");
    registry->blockOnCall(3);
    read(id);
    std::barrier gate(2);
    std::thread other([&] {
        read(id);
        // One join plus 4097 new flights must be rejected atomically.
        SegmentManagerTestPeer::exceedQueueCapacity(*manager, id, 4097);
        gate.arrive_and_wait();
        gate.arrive_and_wait();
        expireAndRead(id);
        EXPECT_FALSE(slot(id));
    });
    gate.arrive_and_wait();
    expireAndRead(id);
    EXPECT_TRUE(registry->waitForFetch("peer", 3));
    gate.arrive_and_wait();
    other.join();
    EXPECT_EQ(stats().rejected_batches_total, 1);
    EXPECT_EQ(stats().waiters, 1);
    EXPECT_EQ(stats().table_size, 1);
    EXPECT_EQ(stats().coalesced_waiters_total, 0);
    registry->release();
    ASSERT_TRUE(ready(slot(id)));
    EXPECT_EQ(stats().waiters_accepted_total, 1);
    EXPECT_EQ(stats().waiters_discarded_total, 0);
}

// Check the emitted fields as well as the counters: a joined waiter must
// never be reported as another worker query in a single-run log analysis.
class RefreshLogSink final : public google::LogSink {
   public:
    RefreshLogSink() { google::AddLogSink(this); }
    ~RefreshLogSink() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity severity, const char*, const char*, int,
              const std::tm*, const char* message, size_t size) override {
        if (severity != google::GLOG_INFO) return;
        std::string line(message, size);
        if (!line.starts_with("tent_refresh_diag event=")) return;
        std::lock_guard lock(mu_);
        lines_.push_back(std::move(line));
    }

    size_t count(const std::string& event, const std::string& fields = {}) {
        std::lock_guard lock(mu_);
        size_t result = 0;
        for (const auto& line : lines_)
            if (line.starts_with("tent_refresh_diag event=" + event + " ") &&
                line.find(fields) != std::string::npos)
                ++result;
        return result;
    }

   private:
    std::mutex mu_;
    std::vector<std::string> lines_;
};

TEST_F(RemoteRefreshTest, MixedBatchSurvivesOriginalSubmitterExit) {
    RefreshLogSink logs;
    installHooks();
    auto fast = open("fast"), held = open("held"), extra = open("extra");
    registry->blockOnCall(3, "held");
    read(fast);
    auto old_held = read(held);
    read(extra);
    SegmentDescRef published;
    std::barrier gate(2);
    std::thread owner([&] {
        read(fast);
        read(held);
        expireAndRead(fast);
        published = consume(fast);
        gate.arrive_and_wait();
        gate.arrive_and_wait();
    });
    gate.arrive_and_wait();
    EXPECT_TRUE(registry->waitForFetch("held", 3));
    EXPECT_EQ(expireAndRead(fast), published);
    EXPECT_EQ(read(held), old_held);
    gate.arrive_and_wait();
    owner.join();
    registry->release();
    EXPECT_NE(consume(held), old_held);
    consume(extra);
    auto s = stats();
    EXPECT_EQ(s.requested_waiters_total, 5);
    EXPECT_EQ(s.adopted_waiters_total, 1);
    EXPECT_EQ(s.coalesced_waiters_total, 1);
    EXPECT_EQ(s.submitted_flights_total, 3);
    EXPECT_EQ(s.queries_total, 3);
    EXPECT_EQ(s.waiters_accepted_total, 3);
    EXPECT_EQ(s.waiters_discarded_total, 1);
    EXPECT_EQ(s.waiters, 0);
    manager.reset();  // Join the workers before checking item_done records.
    EXPECT_EQ(logs.count("batch_submit"), 2);
    EXPECT_EQ(logs.count("batch_submit", "requested_items=3 "), 1);
    EXPECT_EQ(logs.count("batch_submit",
                         "adopted_items=1 joined_waiters=1 new_flights=1 "),
              1);
    EXPECT_EQ(logs.count("refresh_adopted"), 1);
    EXPECT_EQ(logs.count("refresh_joined"), 1);
    EXPECT_EQ(logs.count("item_start"), 3);
    EXPECT_EQ(logs.count("item_done", "accepted_waiters=1 "), 3);
    EXPECT_EQ(
        logs.count("queue_shutdown", "queries_total=3 subscriptions_total=3 "),
        1);
}

TEST_F(RemoteRefreshTest, ShutdownDropsQueuedThenJoinsRunningFlights) {
    std::promise<void> release;
    SegmentManagerTestPeer::installHooks(*manager, now_ms, subscriptions,
                                         release.get_future().share());
    std::vector<SegmentID> ids;
    for (int i = 0; i < 5; ++i) ids.push_back(open(std::to_string(i)));
    for (auto id : ids) read(id);
    expireAndRead(ids.front());
    ASSERT_TRUE(waitFor([&] { return subscriptions.load() == 4; }));
    ASSERT_EQ(stats().queued_flights, 1);
    std::vector<decltype(slot(slow))> slots;
    for (auto id : ids) slots.push_back(slot(id));

    // Four subscribers cannot finish yet. A ready slot must therefore be
    // the queued flight cancelled by shutdown before joining the workers.
    std::thread stop([&] { manager.reset(); });
    EXPECT_TRUE(waitFor([&] {
        for (const auto& s : slots)
            if (s && s->ready.load(std::memory_order_acquire)) return true;
        return false;
    }));
    release.set_value();
    stop.join();
    for (const auto& s : slots) {
        ASSERT_TRUE(ready(s));
        EXPECT_FALSE(s->desc);
    }
    EXPECT_EQ(subscriptions.load(), 4);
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
