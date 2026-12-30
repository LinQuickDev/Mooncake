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

#include "tent/runtime/segment_manager.h"

#include <condition_variable>
#include <deque>
#include <exception>
#include <filesystem>
#include <set>
#include <vector>

#include "tent/common/status.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment_registry.h"
#include "tent/common/utils/os.h"

namespace mooncake {
namespace tent {
namespace {
uint64_t nextManagerId() {
    static std::atomic<uint64_t> counter{0};
    return counter.fetch_add(1, std::memory_order_relaxed);
}
}  // namespace

// One admission per expired TLS table. Workers take individual handles so a
// stalled peer does not hold back publication for every other peer. Neither
// the queue nor a worker ever holds a pointer into a submitting thread's TLS.
struct SegmentManager::RefreshQueue {
    struct Item {
        SegmentID handle;
        std::weak_ptr<RefreshResult> result;
    };
    struct Batch {
        uint64_t version;
        Clock::time_point deadline;
        std::vector<Item> items;
    };

    static constexpr size_t kWorkers = 4;
    static constexpr size_t kMaxPending = 4096;

    explicit RefreshQueue(SegmentManager &manager) : manager(manager) {
        try {
            for (size_t i = 0; i < kWorkers; ++i)
                workers.emplace_back([this] { run(); });
        } catch (...) {
            shutdown();
            throw;
        }
    }
    ~RefreshQueue() { shutdown(); }

    bool submit(Batch batch) {
        {
            std::lock_guard guard(mu);
            if (stopping || batch.items.size() > kMaxPending - pending)
                return false;
            batches.push_back(std::move(batch));
            pending += batches.back().items.size();
        }
        cv.notify_all();
        return true;
    }

   private:
    void shutdown() {
        {
            std::lock_guard guard(mu);
            stopping = true;
            batches.clear();
        }
        cv.notify_all();
        for (auto &worker : workers) worker.join();
    }

    void run() {
        for (;;) {
            std::unique_lock lock(mu);
            cv.wait(lock, [&] { return stopping || !batches.empty(); });
            if (stopping) return;
            auto &batch = batches.front();
            const auto version = batch.version;
            const auto deadline = batch.deadline;
            auto item = std::move(batch.items.back());
            batch.items.pop_back();
            --pending;
            if (batch.items.empty()) batches.pop_front();
            lock.unlock();

            if (item.result.expired()) continue;
            auto valid = [&] {
                return Clock::now() < deadline &&
                       manager.version_.load(std::memory_order_acquire) ==
                           version;
            };
            SegmentDescRef next;
            try {
                if (valid()) {
                    auto status = manager.getRemote(next, item.handle);
                    if (!status.ok()) next.reset();
                    if (next && valid() && !item.result.expired())
                        manager.subscribeRemote(next);
                }
            } catch (const std::exception &e) {
                LOG_EVERY_N(WARNING, 100) << "Segment refresh failed for "
                                          << item.handle << ": " << e.what();
                next.reset();
            }
            if (auto result = item.result.lock()) {
                if (valid()) result->desc = std::move(next);
                result->ready.store(true, std::memory_order_release);
            }
        }
    }

    SegmentManager &manager;
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Batch> batches;
    size_t pending = 0;
    bool stopping = false;
    std::vector<std::thread> workers;
};

SegmentManager::SegmentManager(std::unique_ptr<SegmentRegistry> agent)
    : next_id_(1),
      version_(0),
      manager_id_(nextManagerId()),
      registry_(std::move(agent)) {
    local_desc_ = std::make_shared<SegmentDesc>();
    subscribers_lock_ = std::make_shared<RWSpinlock>();
    subscribers_ = std::make_shared<std::unordered_set<std::string>>();
}

SegmentManager::~SegmentManager() { refresh_queue_.reset(); }

Status SegmentManager::openRemote(SegmentID &handle,
                                  const std::string &segment_name) {
    RWSpinlock::WriteGuard guard(lock_);
    if (name_to_id_map_.count(segment_name)) {
        handle = name_to_id_map_.at(segment_name);
    } else {
        handle = next_id_.fetch_add(1, std::memory_order_relaxed);
        name_to_id_map_[segment_name] = handle;
        id_to_name_map_[handle] = segment_name;
        LOG(INFO) << "Opened segment #" << handle << ": " << segment_name;
        version_.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::OK();
}

Status SegmentManager::closeRemote(SegmentID handle) {
    RWSpinlock::WriteGuard guard(lock_);
    if (!id_to_name_map_.count(handle))
        return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
    auto segment_name = id_to_name_map_[handle];
    name_to_id_map_.erase(segment_name);
    id_to_name_map_.erase(handle);
    version_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

Status SegmentManager::updateLocal(
    const std::function<Status(SegmentDesc &)> &mutator) {
    std::lock_guard<std::mutex> g(local_update_mu_);
    // No concurrent writer exists (serialized by local_update_mu_), so
    // reading local_desc_ without local_desc_lock_ is safe here.
    auto next = std::make_shared<SegmentDesc>(*local_desc_);
    CHECK_STATUS(mutator(*next));
    {
        std::unique_lock<std::shared_mutex> guard(local_desc_lock_);
        local_desc_ = std::move(next);
    }
    // Release pairs with the acquire load in getLocal(): a reader that
    // observes the new version must also observe the pointer swap above.
    // With a relaxed bump, on weakly-ordered architectures the version
    // store may become visible before the swap, letting a reader tag the
    // OLD snapshot with the NEW version — which its thread-local cache
    // would then serve until the next publication.
    local_desc_version_.fetch_add(1, std::memory_order_release);
    {
        std::lock_guard<std::mutex> jg(local_json_cache_mu_);
        local_json_cache_.reset();
    }
    return Status::OK();
}

Status SegmentManager::getRemoteCached(SegmentDesc *&desc, SegmentID handle) {
    SegmentDescRef ref;
    CHECK_STATUS(getRemoteCached(ref, handle));
    desc = ref.get();
    return Status::OK();
}

bool SegmentManager::startRefresh(RemoteSegmentCache &cache,
                                  Clock::time_point now) {
    if (cache.id_to_desc_map.empty()) return true;
    // Includes queueing. The registry owns the underlying RPC timeout;
    // this deadline prevents a late completion from extending a cache hit.
    constexpr auto kTaskTimeout = std::chrono::seconds(10);
    if (cache.id_to_desc_map.size() > RefreshQueue::kMaxPending) return false;
    try {
        std::call_once(refresh_once_, [this] {
            refresh_queue_ = std::make_unique<RefreshQueue>(*this);
        });
        cache.refresh_deadline = now + kTaskTimeout;
        RefreshQueue::Batch batch{cache.version, cache.refresh_deadline, {}};
        batch.items.reserve(cache.id_to_desc_map.size());
        for (auto &[id, entry] : cache.id_to_desc_map) {
            entry.refresh = std::make_shared<RefreshResult>();
            batch.items.push_back({id, entry.refresh});
        }
        return refresh_queue_->submit(std::move(batch));
    } catch (const std::exception &e) {
        LOG(WARNING) << "Could not schedule segment refresh: " << e.what();
        return false;
    }
}

void SegmentManager::subscribeRemote(const SegmentDescRef &desc) {
    const auto &peer = desc->rpc_server_addr;
    auto local = getLocal();
    if (!peer.empty() && !local->rpc_server_addr.empty()) {
        ControlClient::subscribeSegmentUpdateAsync(peer,
                                                   local->rpc_server_addr);
    } else {
        LOG_EVERY_N(ERROR, 100)
            << "Unexpected empty RPC address, peer: '" << peer << "', local: '"
            << local->rpc_server_addr << "'";
    }
}

Status SegmentManager::getRemoteCached(SegmentDescRef &desc, SegmentID handle) {
    auto &cache = tl_remote_cache_.get();
    const auto now = Clock::now();
    const auto version = version_.load(std::memory_order_acquire);
    auto &entries = cache.id_to_desc_map;

    // Erasing a TLS entry also discards its result slot, so even a retry
    // within the same version cannot pick up an earlier completion.
    auto consume = [&](CachedRemote &entry) {
        if (!entry.refresh) return true;
        if (!entry.refresh->ready.load(std::memory_order_acquire))
            return now < cache.refresh_deadline;
        auto refreshed = std::move(entry.refresh);
        if (!refreshed->desc) return false;
        entry.desc = std::move(refreshed->desc);
        return true;
    };

    if (cache.version != version) {
        entries.clear();
        cache.version = version;
        cache.last_refresh = now;
    } else if (now - cache.last_refresh >=
               std::chrono::milliseconds(TENT_SEGMENT_DESC_TTL_MS)) {
        // Some cold entries may still have unconsumed results from the
        // previous round. Never extend a failed entry into a new round.
        for (auto it = entries.begin(); it != entries.end();) {
            if (consume(it->second))
                ++it;
            else
                it = entries.erase(it);
        }
        if (!startRefresh(cache, now)) {
            LOG_EVERY_N(WARNING, 100) << "Segment refresh unavailable; "
                                         "falling back to synchronous lookup";
            entries.clear();
        }
        cache.last_refresh = now;
    }

    auto it = entries.find(handle);
    if (it != entries.end()) {
        const bool refreshing = it->second.refresh != nullptr;
        if (consume(it->second)) {
            // A close or update may race with scheduling or publication.
            // Keep the extra version check off the ordinary hit path.
            if (!refreshing ||
                version_.load(std::memory_order_acquire) == version) {
                desc = it->second.desc;
                return Status::OK();
            }
        }
        entries.erase(it);
    }

    SegmentDescRef fresh;
    auto status = getRemote(fresh, handle);
    if (!status.ok()) return status;
    if (!fresh) return Status::InvalidEntry("Empty remote segment descriptor");
    entries.emplace(handle, CachedRemote{fresh, nullptr});
    subscribeRemote(fresh);
    desc = std::move(fresh);
    return Status::OK();
}

Status SegmentManager::getRemote(SegmentDescRef &desc, SegmentID handle) {
    // Only the id_to_name lookup needs the lock.
    std::string segment_name;
    {
        RWSpinlock::ReadGuard guard(lock_);
        auto it = id_to_name_map_.find(handle);
        if (it == id_to_name_map_.end()) {
            return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
        }
        segment_name = it->second;
    }
    if (segment_name.starts_with(kLocalFileSegmentPrefix)) {
        CHECK_STATUS(makeFileRemote(desc, segment_name));
    } else {
        CHECK_STATUS(registry_->getSegmentDesc(desc, segment_name));
    }
    return Status::OK();
}

Status SegmentManager::getRemote(SegmentDescRef &desc,
                                 const std::string &segment_name) {
    return registry_->getSegmentDesc(desc, segment_name);
}

Status SegmentManager::invalidateRemote(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return Status::OK();
    auto &cache = tl_remote_cache_.get();
    cache.id_to_desc_map.erase(handle);
    return Status::OK();
}

Status SegmentManager::invalidateAllCacheForRemote(
    const std::string &segment_name) {
    // TODO: Optimize if this becomes a bottleneck.
    // Currently, this invalidates all cached segments globally instead of
    // targeting just the specified segment. This is acceptable because
    // segment updates should be infrequent.
    // A per-segment versioning scheme could be more precise but it could
    // introduce additional complexity and might slightly degrade the
    // fast-path performance of `getRemoteCached`.
    (void)segment_name;
    version_.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

void SegmentManager::addSubscriber(const std::string &subscriber_addr) {
    RWSpinlock::WriteGuard guard(*subscribers_lock_);
    subscribers_->insert(subscriber_addr);
}

Status SegmentManager::makeFileRemote(SegmentDescRef &desc,
                                      const std::string &segment_name) {
    std::string path = segment_name.substr(kLocalFileSegmentPrefix.length());
    if (!file_desc_basepath_.empty()) {
        if (file_desc_basepath_.ends_with("/"))
            path = file_desc_basepath_ + path;
        else
            path = file_desc_basepath_ + "/" + path;
    }

    struct stat st;
    if (stat(path.c_str(), &st) || !S_ISREG(st.st_mode))
        return Status::InvalidArgument(std::string("Invalid path: ") + path);

    desc = std::make_shared<SegmentDesc>();
    desc->name = segment_name;
    desc->type = SegmentType::File;
    desc->machine_id = getLocal()->machine_id;
    FileSegmentDesc detail;
    FileBufferDesc buffer;
    buffer.path = path;
    buffer.length = st.st_size;
    buffer.offset = 0;
    detail.buffers.push_back(buffer);
    desc->detail = detail;
    return Status::OK();
}

std::shared_ptr<const std::string> SegmentManager::getLocalDumpedJson() {
    // Capture the snapshot together with its publication version so a slow
    // dump of an older snapshot can never overwrite the cache entry computed
    // from a newer one. Acquire keeps the tag conservative: the snapshot
    // read below is then guaranteed to be at least as new as the tag.
    auto version = local_desc_version_.load(std::memory_order_acquire);
    auto snapshot = getLocal();
    {
        std::lock_guard<std::mutex> g(local_json_cache_mu_);
        if (local_json_cache_ && local_json_cache_version_ == version)
            return local_json_cache_;
    }
    json j = *snapshot;
    auto computed = std::make_shared<const std::string>(j.dump());

    std::lock_guard<std::mutex> g(local_json_cache_mu_);
    // Store only if no publication happened since we sampled `version`;
    // otherwise this dump is already outdated and must not evict a cache
    // entry computed from a newer snapshot.
    if (local_desc_version_.load(std::memory_order_relaxed) == version &&
        !local_json_cache_) {
        local_json_cache_ = computed;
        local_json_cache_version_ = version;
    }
    return computed;
}

Status SegmentManager::synchronizeLocal() {
    {
        // Serialize {snapshot, put} pairs: without this, a put carrying an
        // older snapshot could complete after (and overwrite) one carrying a
        // newer snapshot in the registry, hiding a completed registration
        // from peers until the next synchronizeLocal call.
        std::lock_guard<std::mutex> g(local_sync_mu_);
        auto snapshot = getLocal();
        CHECK_STATUS(registry_->putSegmentDesc(snapshot));
    }

    std::vector<std::string> subscribers_snapshot;
    {
        RWSpinlock::ReadGuard guard(*subscribers_lock_);
        subscribers_snapshot.reserve(subscribers_->size());
        for (const auto &subscriber : *subscribers_) {
            subscribers_snapshot.emplace_back(subscriber);
        }
    }

    // Avoid holding the lock while issuing RPCs. Since the async RPC is
    // based on coroutine, the callback might be executed on the current thread
    // (e.g., if an error occurs before the first suspension point).
    // Holding the lock here could lead to a deadlock.
    for (const auto &subscriber : subscribers_snapshot) {
        // Remove subscribers that have failed (e.g., peer might shutdown)
        // to avoid repeated RPC failures.
        ControlClient::notifySegmentUpdatedAsync(
            subscriber, getLocal()->name,
            /* on_failure */
            [subscribers = subscribers_, lock = subscribers_lock_, subscriber] {
                RWSpinlock::WriteGuard guard(*lock);
                subscribers->erase(subscriber);
            });
    }
    return Status::OK();
}

Status SegmentManager::deleteLocal() {
    return registry_->deleteSegmentDesc(getLocal()->name);
}

}  // namespace tent
}  // namespace mooncake
