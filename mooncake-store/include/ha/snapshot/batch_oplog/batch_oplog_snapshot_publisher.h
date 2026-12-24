#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "types.h"

namespace mooncake {

class HaKvBackend;
struct KvWriteResult;
class SnapshotMaintenanceLease;

class BatchOpLogSnapshotPublisher {
   public:
    BatchOpLogSnapshotPublisher(HaKvBackend& backend, std::string cluster_id,
                                std::string source_id = std::string());

    ErrorCode Publish(const SnapshotMaintenanceLease& lease,
                      std::string_view descriptor_json,
                      std::optional<std::string>* expected_fallback = nullptr);

    // Callers must retain the candidate when the outcome is unknown.
    KvWriteResult PublishWithResult(
        const SnapshotMaintenanceLease& lease, std::string_view descriptor_json,
        std::optional<std::string>* expected_fallback = nullptr);

   private:
    HaKvBackend& backend_;
    std::string cluster_id_;
    std::string source_id_;
};

}  // namespace mooncake
