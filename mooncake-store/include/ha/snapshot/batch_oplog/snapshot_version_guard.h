#pragma once

#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>

namespace mooncake {

// In-process per-version read/write exclusion. Lifetime rules: every pin holds
// its Entry via shared_ptr for at least as long as its lock is held; destructor
// and move-assignment ALWAYS unlock the old lock before releasing old Entry.
class SnapshotVersionGuard {
   public:
    class SharedPin {
       public:
        SharedPin() = default;
        ~SharedPin() {
            if (lock_.owns_lock()) lock_.unlock();
            entry_.reset();
        }
        SharedPin(SharedPin&& other) noexcept
            : entry_(std::move(other.entry_)), lock_(std::move(other.lock_)) {}
        SharedPin& operator=(SharedPin&& other) noexcept {
            if (this != &other) {
                if (lock_.owns_lock()) lock_.unlock();
                entry_.reset();
                lock_ = std::move(other.lock_);
                entry_ = std::move(other.entry_);
            }
            return *this;
        }
        SharedPin(const SharedPin&) = delete;
        SharedPin& operator=(const SharedPin&) = delete;
        bool owns_lock() const { return lock_.owns_lock(); }

       private:
        friend class SnapshotVersionGuard;
        SharedPin(std::shared_lock<std::shared_mutex> lock,
                  std::shared_ptr<void> entry)
            : entry_(std::move(entry)), lock_(std::move(lock)) {}

        // Destroyed AFTER lock_ (declaration order); entry_ outlives lock_.
        std::shared_ptr<void> entry_;
        std::shared_lock<std::shared_mutex> lock_;
    };

    class ExclusivePin {
       public:
        ExclusivePin() = default;
        ~ExclusivePin() {
            if (lock_.owns_lock()) lock_.unlock();
            entry_.reset();
        }
        ExclusivePin(ExclusivePin&& other) noexcept
            : entry_(std::move(other.entry_)), lock_(std::move(other.lock_)) {}
        ExclusivePin& operator=(ExclusivePin&& other) noexcept {
            if (this != &other) {
                if (lock_.owns_lock()) lock_.unlock();
                entry_.reset();
                lock_ = std::move(other.lock_);
                entry_ = std::move(other.entry_);
            }
            return *this;
        }
        ExclusivePin(const ExclusivePin&) = delete;
        ExclusivePin& operator=(const ExclusivePin&) = delete;

        bool owns_lock() const { return lock_.owns_lock(); }
        explicit operator bool() const { return owns_lock(); }

       private:
        friend class SnapshotVersionGuard;
        ExclusivePin(std::unique_lock<std::shared_mutex> lock,
                     std::shared_ptr<void> entry)
            : entry_(std::move(entry)), lock_(std::move(lock)) {}

        std::shared_ptr<void> entry_;
        std::unique_lock<std::shared_mutex> lock_;
    };

    SharedPin AcquireShared(const std::string& snapshot_id);
    ExclusivePin TryAcquireExclusive(const std::string& snapshot_id);

    size_t size_for_testing() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return entries_.size();
    }

   private:
    struct Entry {
        std::shared_mutex mutex;
    };

    std::shared_ptr<Entry> GetEntry(const std::string& snapshot_id);
    void PruneLocked();

    mutable std::mutex mutex_;
    // weak_ptr so map pruning can NEVER destroy a locked Entry; lock lifetime
    // is owned solely by the pin handle.
    std::map<std::string, std::weak_ptr<Entry>> entries_;
};

}  // namespace mooncake
