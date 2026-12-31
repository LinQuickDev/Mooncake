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
#include <exception>
#include <filesystem>
#include <list>
#include <set>
#include <utility>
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

std::string singleLineLogText(std::string text) {
    for (char &c : text) {
        if (c == '\n' || c == '\r' || c == '\t') c = ' ';
    }
    return text;
}
}  // namespace

// All flights belong to this manager. The queue never owns a TLS entry.
// A worker owns its flight while doing I/O, even if its handle is revoked.
struct SegmentManager::RefreshQueue {
    static constexpr size_t kWorkers = 4;
    static constexpr size_t kMaxPending = 4096;
    static constexpr auto kReuseWindow = std::chrono::seconds(1);
    static constexpr auto kTimeout = std::chrono::seconds(10);

    struct Waiter {
        std::weak_ptr<RefreshResult> slot;
        Clock::time_point deadline;
    };
    enum class State { Queued, Running, Completed };
    struct Flight {
        uint64_t id, batch_id, version;
        SegmentID handle;
        Clock::time_point submitted_at;
        State state = State::Queued;
        std::vector<Waiter> waiters;
        SegmentDescRef desc;
        Clock::time_point completed_at{};

        Clock::time_point latestDeadline() const {
            auto latest = submitted_at + kTimeout;
            for (const auto &w : waiters)
                if (w.deadline > latest) latest = w.deadline;
            return latest;
        }

        bool hasWaiter(Clock::time_point now) const {
            for (const auto &w : waiters)
                if (now < w.deadline && !w.slot.expired()) return true;
            return false;
        }
    };
    using Job = std::shared_ptr<Flight>;

    explicit RefreshQueue(SegmentManager &manager) : manager(manager) {}
    ~RefreshQueue() { shutdown(); }

    void start() {
        workers.reserve(kWorkers);
        while (workers.size() < kWorkers)
            workers.emplace_back([this] { run(); });
        LOG(INFO) << "tent_refresh_diag event=queue_start manager_id="
                  << manager.manager_id_ << " workers=" << kWorkers
                  << " max_pending_flights=" << kMaxPending
                  << " reuse_window_ms=" << millis(kReuseWindow)
                  << " desc_ttl_ms=" << TENT_SEGMENT_DESC_TTL_MS;
    }

    // Called under the handle map lock for open, close and explicit retry.
    // No path holding mu acquires the handle map lock.
    void invalidateAll() {
        std::lock_guard guard(mu);
        manager.version_.fetch_add(1, std::memory_order_release);
        cancelQueued();
        flights.clear();
    }

    void invalidate(SegmentID handle, RemoteHandle &source) {
        std::lock_guard guard(mu);
        source.generation.fetch_add(1, std::memory_order_release);
        auto it = flights.find(handle);
        if (it == flights.end()) return;
        if (it->second->state == State::Queued) {
            pending.remove(it->second);
            cancel(*it->second);
            queued.store(pending.size(), std::memory_order_relaxed);
        }
        flights.erase(it);
    }

    // Only the submitting thread ever reads or changes these TLS entries.
    // Plan all allocations before committing any waiter or TLS change.
    bool submit(RemoteSegmentCache &cache, Clock::time_point submitted_at) {
        enum class Action { Start, Join, Adopt };
        struct Registration {
            CachedRemote *entry;
            Job job;
            Action action;
            std::shared_ptr<RefreshResult> slot;
            size_t waiter_count = 0;
            int64_t age_us = 0;
        };
        const auto deadline = submitted_at + kTimeout;
        const auto requested = cache.id_to_desc_map.size();
        std::vector<Registration> plan;
        std::list<Job> additions;
        size_t joined = 0, adopted = 0;
        std::unique_lock lock(mu);
        const auto now = manager.refreshNow();
        const auto before = flights.size();
        prune(now);
        const auto removed = before - flights.size();
        const char *reason = nullptr;
        if (stopping)
            reason = "stopping";
        else if (cache.version !=
                 manager.version_.load(std::memory_order_acquire))
            reason = "version_changed";
        else if (now >= deadline)
            reason = "deadline_expired";

        size_t new_count = 0;
        if (!reason) {
            for (const auto &[handle, entry] : cache.id_to_desc_map)
                if (!flights.count(handle)) ++new_count;
            if (new_count > kMaxPending - pending.size()) reason = "capacity";
        }
        if (reason) {
            ++totals.rejected_batches_total;
            totals.rejected_items_total += requested;
            const auto stats = snapshotLocked();
            lock.unlock();
            LOG(WARNING) << "tent_refresh_diag event=batch_rejected manager_id="
                         << manager.manager_id_ << " reason=" << reason
                         << " version=" << cache.version
                         << " requested_items=" << requested
                         << " required_flights=" << new_count
                         << " queued_flights=" << stats.queued_flights
                         << " inflight_flights=" << stats.inflight_flights
                         << " max_pending_flights=" << kMaxPending
                         << " rejected_batches_total="
                         << stats.rejected_batches_total
                         << " rejected_items_total="
                         << stats.rejected_items_total << " sync_fallback=1";
            return false;
        }

        const auto batch_id = totals.submitted_batches_total + 1;
        auto next_id = last_id.load(std::memory_order_relaxed);
        plan.reserve(requested);
        for (auto &[handle, entry] : cache.id_to_desc_map) {
            auto it = flights.find(handle);
            Job job;
            Action action;
            if (it == flights.end()) {
                job = std::make_shared<Flight>();
                job->id = ++next_id;
                job->batch_id = batch_id;
                job->version = cache.version;
                job->handle = handle;
                job->submitted_at = submitted_at;
                additions.push_back(job);
                action = Action::Start;
            } else {
                job = it->second;
                // A synchronous load after this flight started already gave
                // this TLS entry a newer observation. Never roll it back.
                if (entry.loaded_after >= job->id) continue;
                if (job->state == State::Completed) {
                    ++adopted;
                    plan.push_back({&entry,
                                    job,
                                    Action::Adopt,
                                    {},
                                    0,
                                    micros(now - job->completed_at)});
                    continue;
                }
                ++joined;
                action = Action::Join;
            }
            auto slot = std::make_shared<RefreshResult>();
            slot->batch_id = batch_id;
            slot->flight_id = job->id;
            job->waiters.reserve(job->waiters.size() + 1);
            plan.push_back({&entry, job, action, std::move(slot),
                            job->waiters.size() + 1});
        }
        try {
            for (const auto &job : additions) flights.emplace(job->handle, job);
        } catch (...) {
            for (const auto &job : additions) flights.erase(job->handle);
            throw;
        }
        // No allocations below this point. Publish the complete batch or none.
        pending.splice(pending.end(), additions);
        queued.store(pending.size(), std::memory_order_relaxed);
        last_id.store(next_id, std::memory_order_release);
        cache.refresh_deadline = deadline;
        for (auto &r : plan) {
            auto &entry = *r.entry;
            entry.generation =
                entry.source->generation.load(std::memory_order_acquire);
            if (r.action == Action::Adopt) {
                entry.desc = r.job->desc;
                entry.loaded_after = r.job->id;
            } else {
                r.job->waiters.push_back({r.slot, deadline});
                entry.refresh = std::move(r.slot);
            }
        }
        totals.submitted_batches_total = batch_id;
        totals.requested_waiters_total += plan.size();
        totals.adopted_waiters_total += adopted;
        totals.coalesced_waiters_total += joined;
        totals.submitted_flights_total += new_count;
        const auto stats = snapshotLocked();
        lock.unlock();
        if (new_count) cv.notify_all();
        LOG(INFO)
            << "tent_refresh_diag event=batch_submit manager_id="
            << manager.manager_id_ << " batch_id=" << batch_id
            << " version=" << cache.version
            << " desc_ttl_ms=" << TENT_SEGMENT_DESC_TTL_MS
            << " deadline_ms=" << millis(deadline - submitted_at)
            << " requested_items=" << plan.size()
            << " already_fresh_items=" << requested - plan.size()
            << " adopted_items=" << adopted << " joined_waiters=" << joined
            << " new_flights=" << new_count << " table_size_before=" << before
            << " pruned_flights=" << removed
            << " pruned_flights_total=" << stats.pruned_flights_total
            << " table_size=" << stats.table_size
            << " queued_flights=" << stats.queued_flights
            << " inflight_flights=" << stats.inflight_flights
            << " submitted_batches_total=" << stats.submitted_batches_total
            << " requested_waiters_total=" << stats.requested_waiters_total
            << " adopted_waiters_total=" << stats.adopted_waiters_total
            << " coalesced_waiters_total=" << stats.coalesced_waiters_total
            << " submitted_flights_total=" << stats.submitted_flights_total
            << " cancelled_queued_total=" << stats.cancelled_queued_total
            << " sync_queries_total=" << stats.sync_queries_total
            << " sync_subscriptions_total=" << stats.sync_subscriptions_total;
        for (const auto &r : plan) {
            if (r.action == Action::Start) continue;
            LOG(INFO) << "tent_refresh_diag event="
                      << (r.action == Action::Adopt ? "refresh_adopted"
                                                    : "refresh_joined")
                      << " manager_id=" << manager.manager_id_
                      << " batch_id=" << batch_id
                      << " version=" << cache.version
                      << " handle=" << r.job->handle
                      << " flight_id=" << r.job->id
                      << " leader_batch_id=" << r.job->batch_id
                      << " result_age_us=" << r.age_us
                      << " waiter_count=" << r.waiter_count
                      << " deadline_remaining_us=" << micros(deadline - now);
        }
        return true;
    }

    void discardSlot(SegmentID handle, uint64_t version,
                     const CachedRemote &entry, const char *reason) {
        if (!entry.refresh) return;
        const auto count =
            discarded.fetch_add(1, std::memory_order_relaxed) + 1;
        LOG(INFO)
            << "tent_refresh_diag event=refresh_result_discarded manager_id="
            << manager.manager_id_ << " version=" << version
            << " handle=" << handle << " reason=" << reason
            << " batch_id=" << entry.refresh->batch_id
            << " flight_id=" << entry.refresh->flight_id
            << " version_discarded_total=" << count;
    }

    void resetCache(RemoteSegmentCache &cache, uint64_t version,
                    Clock::time_point now) {
        for (const auto &[handle, entry] : cache.id_to_desc_map)
            discardSlot(handle, cache.version, entry, "version_changed");
        cache.id_to_desc_map.clear();
        cache.version = version;
        cache.last_refresh = now;
    }

    // Fast hits never enter this function. An in-flight hit uses only TLS,
    // the result slot, and atomics, including its diagnostic counters.
    bool consume(RemoteSegmentCache &cache, SegmentID handle,
                 CachedRemote &entry, bool trace) {
        const auto &slot = entry.refresh;
        const auto now = manager.refreshNow();
        const bool ready = slot->ready.load(std::memory_order_acquire);
        const bool valid =
            cache.version == manager.version_.load(std::memory_order_acquire) &&
            entry.generation ==
                entry.source->generation.load(std::memory_order_acquire);
        const char *event;
        bool keep = false;
        if (!valid) {
            event = "refresh_result_discarded";
            discarded.fetch_add(1, std::memory_order_relaxed);
        } else if (ready && slot->desc) {
            entry.desc = slot->desc;
            entry.loaded_after = slot->flight_id;
            event = "refresh_result_consumed";
            consumed.fetch_add(1, std::memory_order_relaxed);
            keep = true;
        } else if (ready) {
            event = "refresh_result_empty";
            empty.fetch_add(1, std::memory_order_relaxed);
        } else if (now >= cache.refresh_deadline) {
            event = "refresh_wait_expired";
            expired.fetch_add(1, std::memory_order_relaxed);
        } else {
            event = "stale_served";
            stale.fetch_add(1, std::memory_order_relaxed);
            keep = true;
        }
        if (trace) {
            LOG(INFO) << "tent_refresh_diag event=" << event
                      << " manager_id=" << manager.manager_id_
                      << " version=" << cache.version << " handle=" << handle
                      << " flight_id=" << slot->flight_id
                      << " batch_id=" << slot->batch_id << " refresh_age_us="
                      << micros(now - (cache.refresh_deadline - kTimeout))
                      << " deadline_remaining_us="
                      << micros(cache.refresh_deadline - now)
                      << " queued_flights="
                      << queued.load(std::memory_order_relaxed)
                      << " inflight_flights="
                      << active.load(std::memory_order_relaxed)
                      << " stale_served_total="
                      << stale.load(std::memory_order_relaxed)
                      << " results_consumed_total="
                      << consumed.load(std::memory_order_relaxed)
                      << " results_empty_total="
                      << empty.load(std::memory_order_relaxed)
                      << " wait_expired_total="
                      << expired.load(std::memory_order_relaxed)
                      << " version_discarded_total="
                      << discarded.load(std::memory_order_relaxed)
                      << " sync_lookup=" << !keep;
        }
        if (ready || !keep) entry.refresh.reset();
        return keep;
    }

    RefreshStats snapshot() {
        std::lock_guard guard(mu);
        auto s = snapshotLocked();
        for (const auto &[handle, job] : flights) {
            s.completed_flights += job->state == State::Completed;
            s.waiters += job->waiters.size();
        }
        return s;
    }

    std::atomic<uint64_t> last_id{0};
    std::atomic<uint64_t> sync_queries{0};
    std::atomic<uint64_t> sync_subscriptions{0};

   private:
    static int64_t micros(Clock::duration duration) {
        return std::chrono::duration_cast<std::chrono::microseconds>(duration)
            .count();
    }
    static int64_t millis(Clock::duration duration) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(duration)
            .count();
    }

    RefreshStats snapshotLocked() const {
        auto s = totals;
        s.table_size = flights.size();
        s.queued_flights = pending.size();
        s.inflight_flights = active.load(std::memory_order_relaxed);
        s.stale_served_total = stale.load(std::memory_order_relaxed);
        s.results_consumed_total = consumed.load(std::memory_order_relaxed);
        s.results_empty_total = empty.load(std::memory_order_relaxed);
        s.wait_expired_total = expired.load(std::memory_order_relaxed);
        s.version_discarded_total = discarded.load(std::memory_order_relaxed);
        s.sync_queries_total = sync_queries.load(std::memory_order_relaxed);
        s.sync_subscriptions_total =
            sync_subscriptions.load(std::memory_order_relaxed);
        return s;
    }

    // Running jobs are detached, not destroyed: only their worker completes
    // their waiters. A detached worker cannot erase a newer job for the handle.
    void cancel(Flight &job) {
        ++totals.cancelled_queued_total;
        totals.waiters_discarded_total += job.waiters.size();
        for (const auto &w : job.waiters)
            if (auto slot = w.slot.lock())
                slot->ready.store(true, std::memory_order_release);
    }

    void cancelQueued() {
        for (const auto &job : pending) cancel(*job);
        pending.clear();
        queued.store(0, std::memory_order_relaxed);
    }

    void prune(Clock::time_point now) {
        // Removing a completed job never invalidates already published slots.
        for (auto it = flights.begin(); it != flights.end();) {
            const auto &job = it->second;
            if (job->state == State::Completed) {
                if (now - job->completed_at < kReuseWindow) {
                    ++it;
                    continue;
                }
            } else if (job->hasWaiter(now)) {
                ++it;
                continue;
            }
            if (job->state == State::Queued) cancel(*job);
            it = flights.erase(it);
            ++totals.pruned_flights_total;
        }
        pending.remove_if(
            [&](const Job &job) { return !flights.count(job->handle); });
        queued.store(pending.size(), std::memory_order_relaxed);
    }

    bool current(const Job &job) const {
        const auto it = flights.find(job->handle);
        return !stopping && it != flights.end() && it->second == job &&
               job->version == manager.version_.load(std::memory_order_acquire);
    }

    bool needed(const Job &job) {
        std::lock_guard guard(mu);
        return current(job) && job->hasWaiter(manager.refreshNow());
    }

    struct Outcome {
        bool queried = false;
        bool subscribed = false;
        const char *failure = nullptr;
        int status_code = 0;
        std::string error;
        SegmentDescRef desc;
    };

    Outcome fetch(const Job &job) {
        Outcome outcome;
        if (!needed(job)) return outcome;
        try {
            outcome.queried = true;
            auto status = manager.getRemote(outcome.desc, job->handle);
            if (!status.ok()) {
                outcome.failure = "get_remote_failed";
                outcome.status_code = static_cast<int>(status.code());
                outcome.error = singleLineLogText(status.ToString());
            } else if (!outcome.desc) {
                outcome.failure = "empty_desc";
            } else if (needed(job)) {
                if (manager.refresh_subscribe_) {
                    manager.refresh_subscribe_(outcome.desc);
                    outcome.subscribed = true;
                } else {
                    outcome.subscribed = manager.subscribeRemote(outcome.desc);
                }
            } else {
                outcome.desc.reset();
            }
        } catch (const std::exception &e) {
            outcome.failure = "exception";
            outcome.error = singleLineLogText(e.what());
        } catch (...) {
            outcome.failure = "exception";
            outcome.error = "unknown exception";
        }
        if (outcome.failure) {
            outcome.desc.reset();
            if (!outcome.error.empty()) {
                LOG_EVERY_N(WARNING, 100)
                    << "Segment refresh failed for " << job->handle << ": "
                    << outcome.error;
            }
        }
        return outcome;
    }

    void finish(const Job &job, const Outcome &result,
                Clock::time_point dequeued, Clock::time_point started) {
        std::unique_lock lock(mu);
        const bool publishable = current(job);
        const auto waiter_count = job->waiters.size();
        size_t live = 0, accepted = 0;
        const auto latest = job->latestDeadline();
        for (const auto &w : job->waiters) {
            auto slot = w.slot.lock();
            if (!slot) continue;
            ++live;
            if (publishable && result.desc &&
                manager.refreshNow() < w.deadline) {
                slot->desc = result.desc;
                ++accepted;
            }
            slot->ready.store(true, std::memory_order_release);
        }
        const auto done = manager.refreshNow();
        const char *outcome;
        const char *category;
        if (accepted) {
            job->state = State::Completed;
            job->desc = result.desc;
            job->completed_at = done;
            ++totals.ok_flights_total;
            outcome = category = "ok";
        } else {
            if (publishable) flights.erase(job->handle);
            if (result.failure) {
                ++totals.failed_flights_total;
                outcome = result.failure;
                category = "failed";
            } else {
                ++totals.skipped_flights_total;
                outcome = !publishable ? "invalidated"
                          : !live      ? "no_waiters"
                                       : "deadline_expired";
                category = "skipped";
            }
        }
        std::vector<Waiter>().swap(job->waiters);
        active.fetch_sub(1, std::memory_order_relaxed);
        ++totals.finished_flights_total;
        totals.queries_total += result.queried;
        totals.subscriptions_total += result.subscribed;
        totals.waiters_accepted_total += accepted;
        totals.waiters_discarded_total += waiter_count - accepted;
        const auto stats = snapshotLocked();
        lock.unlock();

        LOG(INFO) << "tent_refresh_diag event=item_done manager_id="
                  << manager.manager_id_ << " flight_id=" << job->id
                  << " leader_batch_id=" << job->batch_id
                  << " version=" << job->version << " handle=" << job->handle
                  << " outcome=" << outcome << " category=" << category
                  << " status_code=" << result.status_code
                  << " queried=" << result.queried
                  << " subscription_scheduled=" << result.subscribed
                  << " queue_wait_us=" << micros(dequeued - job->submitted_at)
                  << " refresh_us=" << micros(done - started)
                  << " worker_total_us=" << micros(done - dequeued)
                  << " deadline_remaining_us=" << micros(latest - done)
                  << " leader_deadline_remaining_us="
                  << micros(job->submitted_at + kTimeout - done)
                  << " waiter_count=" << waiter_count
                  << " live_waiters=" << live
                  << " accepted_waiters=" << accepted
                  << " discarded_waiters=" << waiter_count - accepted
                  << " queued_flights=" << stats.queued_flights
                  << " inflight_flights=" << stats.inflight_flights
                  << " finished_flights_total=" << stats.finished_flights_total
                  << " ok_flights_total=" << stats.ok_flights_total
                  << " failed_flights_total=" << stats.failed_flights_total
                  << " skipped_flights_total=" << stats.skipped_flights_total
                  << " queries_total=" << stats.queries_total
                  << " subscriptions_total=" << stats.subscriptions_total
                  << " waiters_accepted_total=" << stats.waiters_accepted_total
                  << " waiters_discarded_total="
                  << stats.waiters_discarded_total
                  << (result.error.empty() ? "" : " error=\"") << result.error
                  << (result.error.empty() ? "" : "\"");
    }

    void run() {
        for (;;) {
            std::unique_lock lock(mu);
            cv.wait(lock, [&] { return stopping || !pending.empty(); });
            if (stopping) return;
            auto job = std::move(pending.front());
            pending.pop_front();
            job->state = State::Running;
            queued.store(pending.size(), std::memory_order_relaxed);
            active.fetch_add(1, std::memory_order_relaxed);
            ++totals.started_flights_total;
            const auto dequeued = manager.refreshNow();
            const auto latest = job->latestDeadline();
            const auto stats = snapshotLocked();
            lock.unlock();

            LOG(INFO) << "tent_refresh_diag event=item_start manager_id="
                      << manager.manager_id_ << " flight_id=" << job->id
                      << " leader_batch_id=" << job->batch_id
                      << " version=" << job->version
                      << " handle=" << job->handle << " queue_wait_us="
                      << micros(dequeued - job->submitted_at)
                      << " deadline_remaining_us=" << micros(latest - dequeued)
                      << " leader_deadline_remaining_us="
                      << micros(job->submitted_at + kTimeout - dequeued)
                      << " queued_flights=" << stats.queued_flights
                      << " inflight_flights=" << stats.inflight_flights
                      << " started_flights_total="
                      << stats.started_flights_total;
            const auto started = manager.refreshNow();
            auto result = fetch(job);
            finish(job, result, dequeued, started);
        }
    }

    void shutdown() {
        if (workers.empty()) return;
        std::unique_lock lock(mu);
        stopping = true;
        const auto dropped = pending.size();
        const auto running = active.load(std::memory_order_relaxed);
        size_t live = 0;
        for (const auto &[handle, job] : flights)
            for (const auto &w : job->waiters) live += !w.slot.expired();
        cancelQueued();
        flights.clear();
        lock.unlock();
        cv.notify_all();
        for (auto &worker : workers) worker.join();
        const auto stats = snapshot();
        LOG(INFO)
            << "tent_refresh_diag event=queue_shutdown manager_id="
            << manager.manager_id_ << " dropped_queued_flights=" << dropped
            << " inflight_flights=" << running << " live_waiters=" << live
            << " submitted_batches_total=" << stats.submitted_batches_total
            << " rejected_batches_total=" << stats.rejected_batches_total
            << " rejected_items_total=" << stats.rejected_items_total
            << " requested_waiters_total=" << stats.requested_waiters_total
            << " adopted_waiters_total=" << stats.adopted_waiters_total
            << " coalesced_waiters_total=" << stats.coalesced_waiters_total
            << " submitted_flights_total=" << stats.submitted_flights_total
            << " cancelled_queued_total=" << stats.cancelled_queued_total
            << " started_flights_total=" << stats.started_flights_total
            << " finished_flights_total=" << stats.finished_flights_total
            << " ok_flights_total=" << stats.ok_flights_total
            << " failed_flights_total=" << stats.failed_flights_total
            << " skipped_flights_total=" << stats.skipped_flights_total
            << " waiters_accepted_total=" << stats.waiters_accepted_total
            << " waiters_discarded_total=" << stats.waiters_discarded_total
            << " results_consumed_total=" << stats.results_consumed_total
            << " stale_served_total=" << stats.stale_served_total
            << " results_empty_total=" << stats.results_empty_total
            << " wait_expired_total=" << stats.wait_expired_total
            << " version_discarded_total=" << stats.version_discarded_total
            << " pruned_flights_total=" << stats.pruned_flights_total
            << " queries_total=" << stats.queries_total
            << " subscriptions_total=" << stats.subscriptions_total
            << " sync_queries_total=" << stats.sync_queries_total
            << " sync_subscriptions_total=" << stats.sync_subscriptions_total;
    }

    SegmentManager &manager;
    std::mutex mu;
    std::condition_variable cv;
    std::unordered_map<SegmentID, Job> flights;
    std::list<Job> pending;
    bool stopping = false;
    RefreshStats totals;
    // Front-end diagnostics must not serialize cache hits on mu.
    std::atomic<size_t> queued{0}, active{0};
    std::atomic<uint64_t> stale{0}, consumed{0}, empty{0}, expired{0},
        discarded{0};
    std::vector<std::thread> workers;
};

SegmentManager::RefreshStats SegmentManager::refreshStats() const {
    return refresh_queue_->snapshot();
}

SegmentManager::SegmentManager(std::unique_ptr<SegmentRegistry> agent)
    : next_id_(1),
      version_(0),
      manager_id_(nextManagerId()),
      registry_(std::move(agent)),
      refresh_queue_(std::make_unique<RefreshQueue>(*this)) {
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
        remote_handles_[handle] = std::make_shared<RemoteHandle>(segment_name);
        LOG(INFO) << "Opened segment #" << handle << ": " << segment_name;
        refresh_queue_->invalidateAll();
    }
    return Status::OK();
}

Status SegmentManager::closeRemote(SegmentID handle) {
    RWSpinlock::WriteGuard guard(lock_);
    if (!remote_handles_.count(handle))
        return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
    const auto &source = remote_handles_.at(handle);
    source->generation.fetch_add(1, std::memory_order_release);
    name_to_id_map_.erase(source->name);
    remote_handles_.erase(handle);
    refresh_queue_->invalidateAll();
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
    try {
        std::call_once(refresh_once_, [this] { refresh_queue_->start(); });
        return refresh_queue_->submit(cache, now);
    } catch (const std::exception &e) {
        LOG(WARNING) << "Could not schedule segment refresh: " << e.what();
        LOG(WARNING) << "tent_refresh_diag event=batch_schedule_failed "
                        "manager_id="
                     << manager_id_ << " version=" << cache.version
                     << " reason=exception"
                     << " cache_items=" << cache.id_to_desc_map.size()
                     << " sync_fallback=1 error=\""
                     << singleLineLogText(e.what()) << "\"";
        return false;
    }
}

bool SegmentManager::subscribeRemote(const SegmentDescRef &desc) {
    const auto &peer = desc->rpc_server_addr;
    auto local = getLocal();
    if (!peer.empty() && !local->rpc_server_addr.empty()) {
        ControlClient::subscribeSegmentUpdateAsync(peer,
                                                   local->rpc_server_addr);
        return true;
    }
    LOG_EVERY_N(ERROR, 100) << "Unexpected empty RPC address, peer: '" << peer
                            << "', local: '" << local->rpc_server_addr << "'";
    return false;
}

Status SegmentManager::getRemoteCached(SegmentDescRef &desc, SegmentID handle) {
    auto &cache = tl_remote_cache_.get();
    const auto now = Clock::now();
    const auto version = version_.load(std::memory_order_acquire);
    auto &entries = cache.id_to_desc_map;
    bool scheduled = false;

    if (cache.version != version) {
        refresh_queue_->resetCache(cache, version, now);
    } else if (now - cache.last_refresh >=
               std::chrono::milliseconds(TENT_SEGMENT_DESC_TTL_MS)) {
        // Consume last round's cold slots first. A failed or timed out slot
        // cannot be carried into a new TTL period by an unrelated request.
        for (auto it = entries.begin(); it != entries.end();) {
            if (it->second.refresh &&
                !refresh_queue_->consume(cache, it->first, it->second, false))
                it = entries.erase(it);
            else
                ++it;
        }
        scheduled = startRefresh(cache, refreshNow());
        if (!scheduled) {
            LOG_EVERY_N(WARNING, 100) << "Segment refresh unavailable; "
                                         "falling back to synchronous lookup";
            LOG(INFO) << "tent_refresh_diag event=sync_fallback manager_id="
                      << manager_id_ << " version=" << cache.version
                      << " reason=batch_not_scheduled"
                      << " cleared_cache_items=" << entries.size()
                      << " desc_ttl_ms=" << TENT_SEGMENT_DESC_TTL_MS;
            entries.clear();
        }
        cache.last_refresh = now;
    }

    auto it = entries.find(handle);
    if (it != entries.end()) {
        auto &entry = it->second;
        // A direct adoption has no slot. Recheck it on the scheduling path
        // without introducing a generation load on ordinary TLS hits.
        bool usable = true;
        if (entry.refresh)
            usable = refresh_queue_->consume(cache, handle, entry, true);
        else if (scheduled)
            usable = version_.load(std::memory_order_acquire) == version &&
                     entry.source->generation.load(std::memory_order_acquire) ==
                         entry.generation;
        if (usable) {
            desc = entry.desc;
            return Status::OK();
        }
        entries.erase(it);
    }

    // Cold loads and explicit retries neither join nor populate the flight
    // table. Retry once if this handle was revoked or a remote update raced
    // the fetch. Unrelated opens/closes merely age out the TLS version tag.
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto updates = remote_updates_.load(std::memory_order_acquire);
        const auto current = version_.load(std::memory_order_acquire);
        if (cache.version != current)
            refresh_queue_->resetCache(cache, current, Clock::now());
        CachedRemote fresh;
        fresh.loaded_after =
            refresh_queue_->last_id.load(std::memory_order_acquire);
        refresh_queue_->sync_queries.fetch_add(1, std::memory_order_relaxed);
        auto status = getRemote(fresh.desc, handle, &fresh);
        if (!status.ok()) return status;
        if (!fresh.desc)
            return Status::InvalidEntry("Empty remote segment descriptor");
        if (updates != remote_updates_.load(std::memory_order_acquire) ||
            fresh.generation !=
                fresh.source->generation.load(std::memory_order_acquire))
            continue;
        if (subscribeRemote(fresh.desc))
            refresh_queue_->sync_subscriptions.fetch_add(
                1, std::memory_order_relaxed);
        desc = fresh.desc;
        entries.emplace(handle, std::move(fresh));
        return Status::OK();
    }
    return Status::InvalidEntry("Remote segment changed during lookup");
}

Status SegmentManager::getRemote(SegmentDescRef &desc, SegmentID handle,
                                 CachedRemote *cold) {
    std::shared_ptr<RemoteHandle> source;
    {
        RWSpinlock::ReadGuard guard(lock_);
        auto it = remote_handles_.find(handle);
        if (it == remote_handles_.end())
            return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
        source = it->second;
        if (cold) {
            cold->source = source;
            cold->generation =
                source->generation.load(std::memory_order_acquire);
        }
    }
    if (source->name.starts_with(kLocalFileSegmentPrefix))
        return makeFileRemote(desc, source->name);
    return registry_->getSegmentDesc(desc, source->name);
}

Status SegmentManager::getRemote(SegmentDescRef &desc,
                                 const std::string &segment_name) {
    return registry_->getSegmentDesc(desc, segment_name);
}

Status SegmentManager::invalidateRemote(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return Status::OK();
    auto &cache = tl_remote_cache_.get();
    auto entry = cache.id_to_desc_map.extract(handle);
    if (!entry.empty())
        refresh_queue_->discardSlot(handle, cache.version, entry.mapped(),
                                    "explicit_invalidation");
    RWSpinlock::ReadGuard guard(lock_);
    auto it = remote_handles_.find(handle);
    if (it != remote_handles_.end())
        refresh_queue_->invalidate(handle, *it->second);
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
    remote_updates_.fetch_add(1, std::memory_order_release);
    refresh_queue_->invalidateAll();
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
