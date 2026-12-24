#pragma once
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "ha/snapshot/batch_oplog/snapshot_version_guard.h"
#include "types.h"

namespace mooncake {
class HaKvBackend;
class SnapshotObjectStore;
class SnapshotMaintenanceLease;

struct PerStreamSnapshotGcOptions {
    // Maximum number of unreferenced snapshot prefixes deleted per call.
    size_t max_prefixes_per_round{8};
    // Required in-process read/reservation guard shared with local readers.
    std::shared_ptr<SnapshotVersionGuard> version_guard;
};

class BatchOpLogSnapshotGc {
   public:
    BatchOpLogSnapshotGc(HaKvBackend&, SnapshotObjectStore&, std::string,
                         std::string, std::string source_id = {});
    ErrorCode Run(const SnapshotMaintenanceLease&, std::string_view published,
                  const std::optional<std::string>& expected_fallback);
    ErrorCode Run(const SnapshotMaintenanceLease&, std::string_view,
                  const std::optional<std::string>&,
                  const std::function<bool()>& cancelled);

    // Per-stream old snapshot object reclamation only: never deletes OpLog
    // batches, never reads or writes compaction_floor, never touches global
    // snapshot keys when source_id is non-empty. Keeps BOTH latest and fallback
    // generations; skips (0 deleted) if fewer than two distinct valid snapshots
    // exist. Returns non-OK without deleting on lease loss at entry, pointer
    // read errors, or integrity failures. deleted_count always reports how many
    // candidate prefixes were deleted (also on partial mid-loop stop).
    ErrorCode RunPerStream(const SnapshotMaintenanceLease& lease,
                           const PerStreamSnapshotGcOptions& options,
                           size_t& deleted_count,
                           const std::function<bool()>& cancelled = {});

   private:
    HaKvBackend& backend_;
    SnapshotObjectStore& store_;
    std::string cluster_, root_;
    std::string source_id_;
};
}  // namespace mooncake
