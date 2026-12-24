#include "rpc_service.h"

#include <cstddef>
#include <functional>
#include <iomanip>
#include <sstream>
#include <string_view>
#include <type_traits>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "ha_metric_manager.h"
#include "common/byte_size.h"
#include "common/scoped_vlog_timer.h"
#include "master_admin_service.h"
#include "master_metric_manager.h"
#include "master_service.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "rpc_worker_pool.h"
#include "rpc_helper.h"
#include "types.h"
#include "version.h"
#include "vsegment/vsegment_metrics.h"

namespace mooncake {
namespace {

std::string ResolveClientHost(MasterService& svc, const UUID& client_id) {
    if (client_id == UUID{}) {
        return "unknown";
    }
    auto ips = svc.QueryIp(client_id);
    if (ips.has_value() && !ips->empty()) {
        std::string out;
        for (const auto& ip : *ips) {
            if (!out.empty()) {
                out += ",";
            }
            out += ip;
        }
        return out;
    }
    return "unknown";
}

tl::expected<TenantId, ErrorCode> ResolveRequestTenantId(std::string_view raw) {
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tenant_id;
}

tl::expected<TenantId, ErrorCode> ResolveTenantIdForWrite(
    std::string_view raw, bool enable_multi_tenants) {
    if (!enable_multi_tenants) {
        return TenantId::Default();
    }
    if (raw.empty()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return tenant_id;
}

template <typename Fn>
auto WithRequestTenant(std::string_view raw, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithRequestTenantBatch(std::string_view raw, size_t result_count,
                            Fn&& fn) {
    using Results = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        using Result = typename Results::value_type;
        return Results(result_count,
                       Result(tl::make_unexpected(tenant_id.error())));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithWriteTenant(std::string_view raw, bool enable_multi_tenants, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveTenantIdForWrite(raw, enable_multi_tenants);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Request>
void BindWeightRequestTenant(Request& request, const TenantId& tenant_id) {
    if constexpr (requires { request.identity.tenant_id; }) {
        request.identity.tenant_id = tenant_id.value();
    } else {
        request.tenant_id = tenant_id.value();
    }
}

template <typename Request, typename Fn>
auto WithWeightRequestTenant(Request request, std::string_view raw,
                             bool enable_multi_tenants, bool write, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const Request&>;
    auto tenant_id =
        write ? ResolveTenantIdForWrite(raw, enable_multi_tenants)
              : ResolveRequestTenantId(
                    enable_multi_tenants ? raw : TenantId::kDefaultValue);
    if (!tenant_id) {
        return Result(
            tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT));
    }
    BindWeightRequestTenant(request, *tenant_id);
    return std::invoke(std::forward<Fn>(fn), request);
}

}  // namespace

WrappedMasterService::WrappedMasterService(
    const WrappedMasterServiceConfig& config,
    HttpMetadataServer* http_metadata_server,
    const std::string& http_metadata_remote_url)
    : master_service_(MasterServiceConfig(config)),
      cfm_rpc_service_(master_service_.GetCfmService()) {
    // Configure metadata cleanup on client timeout. Prefer the co-located
    // in-process server; otherwise fall back to a separately-deployed HTTP
    // metadata server derived from the cluster configuration.
    if (http_metadata_server) {
        master_service_.setHttpMetadataServer(http_metadata_server);
    } else if (!http_metadata_remote_url.empty()) {
        master_service_.setHttpMetadataRemoteUrl(http_metadata_remote_url);
    }
}

WrappedMasterService::~WrappedMasterService() = default;

void WrappedMasterService::SetBatchOpLogTerminalCallback(
    OrderedOpLogWriter::TerminalCallback callback) {
    master_service_.SetBatchOpLogTerminalCallback(std::move(callback));
}

void WrappedMasterService::StopBatchOpLogWriter() {
    master_service_.StopBatchOpLogWriter();
}

void WrappedMasterService::StartStreamSnapshotCompactor() {
    master_service_.StartStreamSnapshotCompactor();
}

void WrappedMasterService::StopHttpMetadataCleanup() {
    master_service_.StopHttpMetadataCleanup();
}

void WrappedMasterService::MarkReadyForServing() {
    master_service_.MarkReadyForServing();
}

void WrappedMasterService::ActivateServing() {
    master_service_.ActivateServing();
}

MasterService::RestoreLifecycleState
WrappedMasterService::GetRestoreLifecycleState() const {
    return master_service_.GetRestoreLifecycleState();
}

tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
WrappedMasterService::CalcCacheStats() {
    return MasterMetricManager::instance().calculate_cache_stats();
}

tl::expected<bool, ErrorCode> WrappedMasterService::ExistKey(
    const std::string& key, const std::string& tenant_id) {
    return execute_rpc(
        "ExistKey", PerfKey::MASTER_RPC_EXIST_KEY,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.ExistKey(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { MasterMetricManager::instance().inc_exist_key_requests(); },
        [] { MasterMetricManager::instance().inc_exist_key_failures(); });
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchExistKey(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchExistKey");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_exist_key_requests(total_keys);

    auto result = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchExistKey(keys, resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < result.size(); ++i) {
        if (!result[i].has_value()) {
            failure_count++;
            auto error = result[i].error();
            LOG(ERROR) << "BatchExistKey failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_exist_key_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_exist_key_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", result.size(),
                      ", success=", result.size() - failure_count,
                      ", failures=", failure_count);
    return result;
}

tl::expected<bool, ErrorCode> WrappedMasterService::ProbeKey(
    const std::string& key, const std::string& tenant_id) {
    return execute_rpc(
        "ProbeKey",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.ProbeKey(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchProbeKey(
    const GrantLeasePolicy& policy, const std::vector<std::string>& keys,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchProbeKey");
    timer.LogRequest("keys_count=", keys.size());

    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchProbeKey(policy, keys,
                                                 resolved_tenant_id);
        });
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
WrappedMasterService::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "BatchQueryIp");
    const size_t total_client_ids = client_ids.size();
    timer.LogRequest("client_ids_count=", total_client_ids);
    MasterMetricManager::instance().inc_batch_query_ip_requests(
        total_client_ids);

    auto result = master_service_.BatchQueryIp(client_ids);

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_client_ids;
    } else {
        for (size_t i = 0; i < client_ids.size(); ++i) {
            const auto& client_id = client_ids[i];
            if (result.value().find(client_id) == result.value().end()) {
                failure_count++;
                MC_VLOG(1) << "BatchQueryIp failed for client_id[" << i << "] '"
                           << client_id << "': not found in results";
            }
        }
    }

    if (failure_count == total_client_ids) {
        MasterMetricManager::instance().inc_batch_query_ip_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_query_ip_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", total_client_ids,
                      ", success=", total_client_ids - failure_count,
                      ", failures=", failure_count);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchReplicaClear");
    const size_t total_keys = object_keys.size();
    timer.LogRequest("object_keys_count=", total_keys,
                     ", client_id=", client_id, ", segment_name=", segment_name,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_batch_replica_clear_requests(
        total_keys);

    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchReplicaClear(
                object_keys, client_id, segment_name,
                resolved_tenant_id.value());
        });

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_keys;
        LOG(WARNING) << "BatchReplicaClear failed: "
                     << toString(result.error());
    } else {
        const size_t cleared_count = result.value().size();
        failure_count = total_keys - cleared_count;
        timer.LogResponse("total=", total_keys, ", cleared=", cleared_count,
                          ", failed=", failure_count);
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_replica_clear_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_replica_clear_partial_success(
            failure_count);
    }

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
WrappedMasterService::GetReplicaListByRegex(const std::string& str,
                                            const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaListByRegex",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.GetReplicaListByRegex(
                        str, resolved_tenant_id);
                });
        },
        [&](auto& timer) { timer.LogRequest("Regex=", str); },
        [] {
            MasterMetricManager::instance()
                .inc_get_replica_list_by_regex_requests();
        },
        [] {
            MasterMetricManager::instance()
                .inc_get_replica_list_by_regex_failures();
        });
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaList(const std::string& key,
                                     const std::string& tenant_id,
                                     uint64_t client_trace_id,
                                     const UUID& client_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "GetReplicaList", PerfKey::MASTER_RPC_GET_REPLICA_LIST,
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    auto result =
                        master_service_.GetReplicaList(key, resolved_tenant_id);
                    // Tell the reader which scope the
                    // object actually lives in, so its
                    // disk-replica verify requests can
                    // name the write scope exactly.
                    if (result) {
                        result->resolved_tenant_id = resolved_tenant_id.value();
                    }
                    return result;
                });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { MasterMetricManager::instance().inc_get_replica_list_requests(); },
        [] {
            MasterMetricManager::instance().inc_get_replica_list_failures();
        });
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "GetReplicaList host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << key << " tenant=" << tenant_id
                     << " replica_count="
                     << (result ? result->replicas.size() : 0)
                     << " latency_us=" << latency_us << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

vsegment::VSegmentPutStartResult WrappedMasterService::VSegmentPutStart(
    const std::string& partition_id, uint64_t route_epoch,
    const std::string& operation_id, uint64_t length,
    const std::string& profile_name) {
    return master_service_.VSegmentPutStart(partition_id, route_epoch,
                                            operation_id, length, profile_name);
}

ErrorCode WrappedMasterService::VSegmentPutEnd(
    const VSegmentDescriptor& replica, uint64_t route_epoch,
    const std::string& operation_id, const std::string& object_id) {
    return master_service_.VSegmentPutEnd(replica, route_epoch, operation_id,
                                          object_id);
}

ErrorCode WrappedMasterService::VSegmentPutRevoke(
    const std::string& partition_id, const std::string& vsegment_id,
    uint64_t route_epoch, const std::string& operation_id) {
    return master_service_.VSegmentPutRevoke(partition_id, vsegment_id,
                                             route_epoch, operation_id);
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaList(const std::vector<std::string>& keys,
                                          const std::string& tenant_id,
                                          uint64_t client_trace_id,
                                          const UUID& client_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    SpDiag::PerfPoint pt(PerfKey::MASTER_RPC_BATCH_GET_REPLICA,
                         SpDiag::PerfLevel::SUB_SYSTEM);
    pt.Start();
    ScopedVLogTimer timer(1, "BatchGetReplicaList");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_get_replica_list_requests(
        total_keys);

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    const auto metadata_query_start =
        sample ? std::chrono::steady_clock::now()
               : std::chrono::steady_clock::time_point{};
    {
        SpDiag::PerfPoint pt_convert(PerfKey::MASTER_RPC_RESP_CONVERT,
                                     SpDiag::PerfLevel::SUB_SYSTEM);
        pt_convert.Start();
        results = WithRequestTenantBatch(
            master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                                   : TenantId::kDefaultValue,
            keys.size(), [&](const TenantId& resolved_tenant_id) {
                auto batch = master_service_.BatchGetReplicaList(
                    keys, resolved_tenant_id);
                for (auto& result : batch) {
                    if (result) {
                        result->resolved_tenant_id = resolved_tenant_id.value();
                    }
                }
                return batch;
            });
        pt_convert.End(0);
    }
    const auto metadata_query_end =
        sample ? std::chrono::steady_clock::now()
               : std::chrono::steady_clock::time_point{};

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_NOT_FOUND ||
                error == ErrorCode::REPLICA_IS_NOT_READY) {
                VLOG(1) << "BatchGetReplicaList failed for key[" << i << "] '"
                        << keys[i] << "': " << toString(error);
            } else {
                LOG(ERROR) << "BatchGetReplicaList failed for key[" << i
                           << "] '" << keys[i] << "': " << toString(error);
            }
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_get_replica_list_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance()
            .inc_batch_get_replica_list_partial_success(failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    if (sample) {
        const auto result_scan_end = std::chrono::steady_clock::now();
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                result_scan_end - t0)
                .count();
        MC_LOG(INFO) << "BatchGetReplicaList host="
                     << ResolveClientHost(master_service_, client_id)
                     << " tenant=" << tenant_id << " keys_count=" << total_keys
                     << " success=" << (results.size() - failure_count)
                     << " failures=" << failure_count << " metadata_query_us="
                     << std::chrono::duration_cast<std::chrono::microseconds>(
                            metadata_query_end - metadata_query_start)
                            .count()
                     << " result_scan_us="
                     << std::chrono::duration_cast<std::chrono::microseconds>(
                            result_scan_end - metadata_query_end)
                            .count()
                     << " latency_us=" << latency_us;
    }
    pt.End(failure_count == total_keys ? -1 : 0);
    return results;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaListForAdmin(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchGetReplicaListForAdmin(
                keys, resolved_tenant_id);
        });
    // Admin batch has no envelope: each response carries the layout table for
    // its own vsegment replicas (not perf-critical; no cross-key dedup).
    for (auto& result : results) {
        if (result) master_service_.EnrichVSegmentLayouts(&(*result));
    }
    return results;
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaListForAdmin(const std::string& key,
                                             const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaListForAdmin",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.GetReplicaListForAdmin(
                        key, resolved_tenant_id);
                });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

tl::expected<PutStartResult, ErrorCode> WrappedMasterService::PutStart(
    const UUID& client_id, const std::string& key, const uint64_t slice_length,
    const ReplicateConfig& config, const std::string& tenant_id,
    uint64_t client_trace_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "PutStart", PerfKey::MASTER_RPC_PUT_START,
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id)
                    -> tl::expected<PutStartResult, ErrorCode> {
                    auto vsegment = master_service_.TryVSegmentPutStart(
                        client_id, key, resolved_tenant_id, slice_length,
                        config);
                    if (!vsegment) return tl::make_unexpected(vsegment.error());
                    if (vsegment->has_value()) return std::move(**vsegment);
                    auto descriptors = master_service_.PutStart(
                        client_id, key, resolved_tenant_id, slice_length,
                        config);
                    if (!descriptors) {
                        return tl::make_unexpected(descriptors.error());
                    }
                    return PutStartResult{{}, std::move(descriptors.value())};
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
    if (!result && result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
        MasterMetricManager::instance().inc_put_start_object_already_exists();
    }
    if (!result) {
        LOG(WARNING) << "PutStart failed: key=" << key
                     << " tenant=" << tenant_id
                     << " slice_length=" << slice_length
                     << " error=" << toString(result.error());
    }
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "PutStart host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << key << " tenant=" << tenant_id
                     << " size=" << slice_length << " latency_us=" << latency_us
                     << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::PutEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id,
    uint64_t client_trace_id, const std::string& operation_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "PutEnd", PerfKey::MASTER_RPC_PUT_END,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type,
                                             operation_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
    if (!result) {
        // 兜底失败归因：PutEnd 失败（含 PutEndInternal 静默的 SLOT_NOT_OWNED
        // 路径）意味着对象停留在未完成态，客户端必须感知具体原因。
        LOG(WARNING) << "PutEnd failed: key=" << object_meta.key
                     << ", tenant=" << tenant_id
                     << ", replica_type=" << replica_type
                     << ", error=" << toString(result.error());
    }
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "PutEnd host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << object_meta.key << " tenant=" << tenant_id
                     << " replica_type=" << replica_type
                     << " latency_us=" << latency_us << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::PutRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id, const std::string& operation_id) {
    return execute_rpc(
        "PutRevoke", PerfKey::MASTER_RPC_PUT_REVOKE,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type, operation_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
}

std::vector<tl::expected<PutStartResult, ErrorCode>>
WrappedMasterService::BatchPutStart(const UUID& client_id,
                                    const std::vector<std::string>& keys,
                                    const std::vector<uint64_t>& slice_lengths,
                                    const ReplicateConfig& config,
                                    const std::string& tenant_id,
                                    uint64_t client_trace_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    SpDiag::PerfPoint pt(PerfKey::MASTER_RPC_BATCH_PUT_START,
                         SpDiag::PerfLevel::SUB_SYSTEM);
    pt.Start();
    ScopedVLogTimer timer(1, "BatchPutStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

    std::vector<tl::expected<PutStartResult, ErrorCode>> results;
    results.reserve(keys.size());
    auto resolved_tenant_id = ResolveTenantIdForWrite(
        tenant_id, master_service_.IsTenantQuotaEnabled());

    auto start_one = [&](size_t index, const ReplicateConfig& key_config)
        -> tl::expected<PutStartResult, ErrorCode> {
        auto vsegment = master_service_.TryVSegmentPutStart(
            client_id, keys[index], resolved_tenant_id.value(),
            slice_lengths[index], key_config);
        if (!vsegment) {
            return tl::make_unexpected(vsegment.error());
        }
        if (vsegment->has_value()) {
            return std::move(**vsegment);
        }

        auto descriptors = master_service_.PutStart(
            client_id, keys[index], resolved_tenant_id.value(),
            slice_lengths[index], key_config);
        if (!descriptors) {
            return tl::make_unexpected(descriptors.error());
        }
        return PutStartResult{{}, std::move(descriptors.value())};
    };

    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchPutStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.ValidSessionIds(keys.size())) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR) << "BatchPutStart: per-key hint count does not match keys";
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else if (config.prefer_alloc_in_same_node) {
        ReplicateConfig new_config = config;
        for (size_t i = 0; i < keys.size(); ++i) {
            auto key_config = new_config.ForSingleKey(i);
            auto result = start_one(i, key_config);
            if ((i == 0) && result.has_value()) {
                std::string preferred_segment;
                for (const auto& replica : result->replicas) {
                    if (replica.is_memory_replica()) {
                        auto handles =
                            replica.get_memory_descriptor().buffer_descriptor;
                        if (!handles.transport_endpoint_.empty()) {
                            preferred_segment = handles.transport_endpoint_;
                        }
                    }
                }
                if (!preferred_segment.empty()) {
                    new_config.preferred_segment = preferred_segment;
                }
            }
            results.emplace_back(std::move(result));
        }
    } else {
        ReplicateConfig key_config = config;
        for (size_t i = 0; i < keys.size(); ++i) {
            auto per_key_config = config.ForSingleKey(i);
            results.emplace_back(start_one(i, per_key_config));
        }
    }

    size_t failure_count = 0;
    int64_t already_exists_count = 0;
    int no_available_handle_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                ++already_exists_count;
            } else if (error == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                LOG(ERROR) << "BatchPutStart failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(error);
            }
        }
    }

    MasterMetricManager::instance().inc_batch_put_start_object_already_exists(
        already_exists_count);

    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPutStart failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_start_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_start_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    pt.End(failure_count == total_keys ? -1 : 0);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    ReplicaType replica_type, const std::string& tenant_id,
    uint64_t client_trace_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    SpDiag::PerfPoint pt(PerfKey::MASTER_RPC_BATCH_PUT_END,
                         SpDiag::PerfLevel::SUB_SYSTEM);
    pt.Start();
    ScopedVLogTimer timer(1, "BatchPutEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPutEnd(
                client_id, object_metas, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_end_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_end_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    pt.End(failure_count == total_keys ? -1 : 0);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    ReplicaType replica_type, const std::string& tenant_id) {
    SpDiag::PerfPoint pt(PerfKey::MASTER_RPC_BATCH_PUT_REVOKE,
                         SpDiag::PerfLevel::SUB_SYSTEM);
    pt.Start();
    ScopedVLogTimer timer(1, "BatchPutRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            std::vector<tl::expected<void, ErrorCode>> batch_results;
            batch_results.reserve(keys.size());
            for (const auto& key : keys) {
                batch_results.emplace_back(master_service_.PutRevoke(
                    client_id, key, resolved_tenant_id, replica_type));
            }
            return batch_results;
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_revoke_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_revoke_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    pt.End(failure_count == total_keys ? -1 : 0);
    return results;
}

tl::expected<PutStartResult, ErrorCode> WrappedMasterService::UpsertStart(
    const UUID& client_id, const std::string& key, const uint64_t slice_length,
    const ReplicateConfig& config, const std::string& tenant_id,
    uint64_t client_trace_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "UpsertStart", PerfKey::MASTER_RPC_UPSERT_START,
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id)
                    -> tl::expected<PutStartResult, ErrorCode> {
                    auto descriptors = master_service_.UpsertStart(
                        client_id, key, resolved_tenant_id, slice_length,
                        config);
                    if (!descriptors) {
                        return tl::make_unexpected(descriptors.error());
                    }
                    PutStartResult response{{}, std::move(descriptors.value())};
                    master_service_.EnrichVSegmentLayouts(&response);
                    return response;
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "UpsertStart host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << key << " tenant=" << tenant_id
                     << " size=" << slice_length << " latency_us=" << latency_us
                     << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id,
    uint64_t client_trace_id, const std::string& operation_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "UpsertEnd", PerfKey::MASTER_RPC_UPSERT_END,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type,
                                             operation_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "UpsertEnd host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << object_meta.key << " tenant=" << tenant_id
                     << " replica_type=" << replica_type
                     << " latency_us=" << latency_us << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id, uint64_t client_trace_id,
    const std::string& operation_id) {
    std::unique_ptr<mooncake::logging::ScopedTraceId> trace_scope_;
    if (client_trace_id != 0) {
        trace_scope_ =
            std::make_unique<mooncake::logging::ScopedTraceId>(client_trace_id);
    }
    const bool sample =
        mooncake::logging::ShouldSampleHiFreqLog(client_trace_id);
    const auto t0 = sample ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    auto result = execute_rpc(
        "UpsertRevoke", PerfKey::MASTER_RPC_UPSERT_REVOKE,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type, operation_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
    if (sample) {
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
        MC_LOG(INFO) << "UpsertRevoke host="
                     << ResolveClientHost(master_service_, client_id)
                     << " key=" << key << " tenant=" << tenant_id
                     << " replica_type=" << replica_type
                     << " latency_us=" << latency_us << " status="
                     << (result.has_value() ? "ok" : toString(result.error()));
    }
    return result;
}

std::vector<tl::expected<PutStartResult, ErrorCode>>
WrappedMasterService::BatchUpsertStart(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint64_t>& slice_lengths, const ReplicateConfig& config,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

    std::vector<tl::expected<PutStartResult, ErrorCode>> results;
    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchUpsertStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.ValidSessionIds(keys.size())) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR)
            << "BatchUpsertStart: per-key hint count does not match keys";
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (auto resolved_tenant_id = ResolveTenantIdForWrite(
                   tenant_id, master_service_.IsTenantQuotaEnabled());
               !resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else {
        auto descriptor_results = master_service_.BatchUpsertStart(
            client_id, keys, resolved_tenant_id.value(), slice_lengths, config);
        results.reserve(descriptor_results.size());
        for (auto& descriptors : descriptor_results) {
            if (!descriptors) {
                results.emplace_back(tl::make_unexpected(descriptors.error()));
                continue;
            }
            PutStartResult response{{}, std::move(descriptors.value())};
            master_service_.EnrichVSegmentLayouts(&response);
            results.emplace_back(std::move(response));
        }
    }

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertStart failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_start_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_start_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertEnd(client_id, object_metas,
                                                  resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_end_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_end_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpsertRevoke(const UUID& client_id,
                                        const std::vector<std::string>& keys,
                                        const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertRevoke(client_id, keys,
                                                     resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_revoke_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_revoke_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::Remove(
    const std::string& key, bool force, const std::string& tenant_id) {
    return execute_rpc(
        "Remove", PerfKey::MASTER_RPC_REMOVE,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.Remove(
                                             key, resolved_tenant_id, force);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key, ", force=", force); },
        [] { MasterMetricManager::instance().inc_remove_requests(); },
        [] { MasterMetricManager::instance().inc_remove_failures(); });
}

tl::expected<long, ErrorCode> WrappedMasterService::RemoveByRegex(
    const std::string& str, bool force, const std::string& tenant_id) {
    return execute_rpc(
        "RemoveByRegex", PerfKey::MASTER_RPC_REMOVE_BY_REGEX,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.RemoveByRegex(
                                             str, resolved_tenant_id, force);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("regex=", str, ", force=", force);
        },
        [] { MasterMetricManager::instance().inc_remove_by_regex_requests(); },
        [] { MasterMetricManager::instance().inc_remove_by_regex_failures(); });
}

long WrappedMasterService::RemoveAll(bool force, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_remove_all_requests();
    // Empty tenant_id => clear ALL tenants (broadcast SSD signal to every
    // client, overlapping with metadata deletion). A specific tenant_id =>
    // scoped clear (only signal clients owning that tenant's disk replicas).
    if (tenant_id.empty()) {
        long result = master_service_.RemoveAll(force);
        timer.LogResponse("items_removed=", result);
        return result;
    }
    auto resolved_tenant_id = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved_tenant_id) {
        // Keep the legacy scalar wire result; unlike the other tenant-bearing
        // RPCs, RemoveAll cannot propagate an ErrorCode without a wire change.
        LOG(WARNING) << "RemoveAll rejected an invalid tenant id";
        timer.LogResponse("error=", toString(resolved_tenant_id.error()));
        return 0;
    }
    long result = master_service_.RemoveAll(*resolved_tenant_id, force);
    timer.LogResponse("items_removed=", result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpdateSoftPin(const std::vector<std::string>& keys,
                                         uint64_t ttl_ms,
                                         const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpdateSoftPin(keys, resolved_tenant_id,
                                                      ttl_ms);
        });
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchRemove(
    const std::vector<std::string>& keys, bool force,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRemove");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys, ", force=", force);
    MasterMetricManager::instance().inc_remove_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchRemove(keys, resolved_tenant_id, force);
        });

    size_t failure_count = 0;
    for (const auto& result : results) {
        if (!result.has_value()) {
            failure_count++;
        }
    }
    if (failure_count > 0) {
        MasterMetricManager::instance().inc_remove_failures(failure_count);
    }

    timer.LogResponse("total=", total_keys, ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::MountSegment(
    const Segment& segment, const UUID& client_id) {
    TestFailPoint::Wait("rpc_mount_segment_before_service");
    return execute_rpc(
        "MountSegment", PerfKey::MASTER_RPC_MOUNT_SEGMENT,
        [&] { return master_service_.MountSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("base=", segment.base, ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] { MasterMetricManager::instance().inc_mount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_mount_segment_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MountNoFSegment(
    const NoFSegment& segment, const UUID& client_id) {
    return execute_rpc(
        "MountNoFSegment",
        [&] { return master_service_.MountNoFSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment mount: ", "base=", segment.base,
                             ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_failures();
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::ReMountSegment(
    const std::vector<Segment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountSegment",
        [&] { return master_service_.ReMountSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segments_count=", segments.size(),
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_remount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_remount_segment_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::ReMountNoFSegment(
    const std::vector<NoFSegment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountNoFSegment",
        [&] { return master_service_.ReMountNoFSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment remount: ", "segments_count=",
                             segments.size(), ", client_id=", client_id);
        },
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_failures();
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountSegment", PerfKey::MASTER_RPC_UNMOUNT_SEGMENT,
        [&] { return master_service_.UnmountSegment(segment_id, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_unmount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_unmount_segment_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::GracefulUnmountSegment(
    const UUID& segment_id, const UUID& client_id, uint64_t grace_period_ms) {
    return execute_rpc(
        "GracefulUnmountSegment",
        [&] {
            return master_service_.GracefulUnmountSegment(segment_id, client_id,
                                                          grace_period_ms);
        },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id,
                             ", grace_period_ms=", grace_period_ms);
        },
        [] {
            MasterMetricManager::instance()
                .inc_unmount_segment_requests();  // reuse metric or add new
        },
        [] {
            MasterMetricManager::instance()
                .inc_unmount_segment_failures();  // reuse metric or add new
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountNoFSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountNoFSegment",
        [&] {
            return master_service_.UnmountNoFSegment(segment_id, client_id);
        },
        [&](auto& timer) {
            timer.LogRequest("NoF segment unmount: ", "segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_failures();
        });
}

tl::expected<std::vector<NoFSegment>, ErrorCode>
WrappedMasterService::GetAllNoFSegments() {
    return execute_rpc(
        "GetAllNoFSegments",
        [&] { return master_service_.GetAllNoFSegments(); },
        [&](auto& timer) { timer.LogRequest("Get all NoF segments"); }, [] {},
        [] {});
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
WrappedMasterService::GetNoFSegmentsByName(const std::string& segment_name) {
    return execute_rpc(
        "GetNoFSegmentsByName",
        [&] { return master_service_.GetNoFSegmentsByName(segment_name); },
        [&](auto& timer) { timer.LogRequest("segment_name=", segment_name); },
        [] {}, [] {});
}

tl::expected<CopyStartResponse, ErrorCode> WrappedMasterService::CopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments) {
    return execute_rpc(
        "CopyStart", PerfKey::MASTER_RPC_COPY_START,
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CopyStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segments);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
}

tl::expected<CopyStartResponse, ErrorCode>
WrappedMasterService::DynamicReplicaCopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyStart",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CopyStart(
                        client_id, key, resolved_tenant_id, src_segment,
                        tgt_segments, dynamic_replication_lease_id,
                        dynamic_replication_version_epoch);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyEnd", PerfKey::MASTER_RPC_COPY_END,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyEnd(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyRevoke", PerfKey::MASTER_RPC_COPY_REVOKE,
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyRevoke(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
}

tl::expected<MoveStartResponse, ErrorCode> WrappedMasterService::MoveStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    return execute_rpc(
        "MoveStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.MoveStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segment);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segment=", tgt_segment);
        },
        [] { MasterMetricManager::instance().inc_move_start_requests(); },
        [] { MasterMetricManager::instance().inc_move_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_move_end_requests(); },
        [] { MasterMetricManager::instance().inc_move_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_move_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_move_revoke_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::EvictDiskReplica(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    return execute_rpc(
        "EvictDiskReplica",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.EvictDiskReplica(
                        client_id, key, resolved_tenant_id, replica_type);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", replica_type=", replica_type);
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_requests();
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_failures();
        });
}

tl::expected<bool, ErrorCode> WrappedMasterService::EvictDiskReplicaIfCurrent(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, ReplicaID expected_replica_id) {
    return execute_rpc(
        "EvictDiskReplicaIfCurrent",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.EvictDiskReplicaIfCurrent(
                        client_id, key, resolved_tenant_id, replica_type,
                        expected_replica_id);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", replica_type=", replica_type,
                             ", expected_replica_id=", expected_replica_id);
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_requests();
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_failures();
        });
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchEvictDiskReplica(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::string& tenant_id, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "BatchEvictDiskReplica");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys,
                     ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);
    MasterMetricManager::instance().inc_evict_disk_replica_requests();

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchEvictDiskReplica(
                client_id, keys, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            LOG(WARNING) << "BatchEvictDiskReplica failed for key[" << i
                         << "] '" << keys[i]
                         << "': " << toString(results[i].error());
        }
    }
    if (failure_count > 0) {
        MasterMetricManager::instance().inc_evict_disk_replica_failures();
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    return execute_rpc(
        "CreateCopyTask",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CreateCopyTask(
                                           key, resolved_tenant_id, targets);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", targets_size=", targets.size());
        },
        [] { MasterMetricManager::instance().inc_create_copy_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_copy_task_failures();
        });
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    return execute_rpc(
        "CreateMoveTask",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CreateMoveTask(
                        key, resolved_tenant_id, source, target);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", source=", source, ", target=", target);
        },
        [] { MasterMetricManager::instance().inc_create_move_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_move_task_failures();
        });
}

tl::expected<QueryTaskResponse, ErrorCode> WrappedMasterService::QueryTask(
    const UUID& task_id) {
    return execute_rpc(
        "QueryTask", [&] { return master_service_.QueryTask(task_id); },
        [&](auto& timer) { timer.LogRequest("task_id=", task_id); },
        [] { MasterMetricManager::instance().inc_query_task_requests(); },
        [] { MasterMetricManager::instance().inc_query_task_failures(); });
}

tl::expected<std::vector<TaskAssignment>, ErrorCode>
WrappedMasterService::FetchTasks(const UUID& client_id, size_t batch_size) {
    return execute_rpc(
        "FetchTasks",
        [&] { return master_service_.FetchTasks(client_id, batch_size); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id,
                             ", batch_size=", batch_size);
        },
        [] { MasterMetricManager::instance().inc_fetch_tasks_requests(); },
        [] { MasterMetricManager::instance().inc_fetch_tasks_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    return execute_rpc(
        "MarkTaskToComplete",
        [&] { return master_service_.MarkTaskToComplete(client_id, request); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", task_id=", request.id);
        },
        [] { MasterMetricManager::instance().inc_update_task_requests(); },
        [] { MasterMetricManager::instance().inc_update_task_failures(); });
}

tl::expected<std::string, ErrorCode> WrappedMasterService::GetFsdir() {
    ScopedVLogTimer timer(1, "GetFsdir");
    timer.LogRequest("action=get_fsdir");

    auto result = master_service_.GetFsdir();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
WrappedMasterService::GetStorageConfig() {
    ScopedVLogTimer timer(1, "GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    auto result = master_service_.GetStorageConfig();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<PingResponse, ErrorCode> WrappedMasterService::Ping(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "Ping");
    timer.LogRequest("client_id=", client_id);

    MasterMetricManager::instance().inc_ping_requests();

    auto result = master_service_.Ping(client_id);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> WrappedMasterService::ServiceReady() {
    return GetMooncakeStoreVersion();
}

TieredStorageUsageSnapshot WrappedMasterService::GetStorageUsageSnapshot()
    const {
    return master_service_.GetStorageUsageSnapshot();
}

tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::ListTenantQuotaSnapshots() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->ListSnapshots();
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::GetTenantQuotaSnapshot(const std::string& tenant_id) {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return WithRequestTenant(
        tenant_id,
        [&](const TenantId& resolved_tenant_id)
            -> tl::expected<TenantQuotaSnapshot, ErrorCode> {
            auto snapshot = quota->GetSnapshot(resolved_tenant_id);
            if (!snapshot.has_value()) {
                return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            return snapshot.value();
        });
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::UpsertTenantQuotaPolicy(const std::string& tenant_id,
                                              uint64_t requested_quota_bytes) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return quota->UpsertPolicy(resolved_tenant_id, requested_quota_bytes);
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::DeleteTenantQuotaPolicy(const std::string& tenant_id) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return quota->DeletePolicy(resolved_tenant_id);
}

tl::expected<uint64_t, ErrorCode>
WrappedMasterService::GetTenantQuotaAllocatableCapacityBytes() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->AllocatableCapacityBytes();
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllKeysForAdmin() {
    // Compatibility endpoint: /get_all_keys historically listed only the
    // default tenant's keys.
    return master_service_.GetAllKeys(TenantId::Default());
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllSegmentsForAdmin() {
    return master_service_.GetAllSegments();
}

tl::expected<std::vector<MasterService::SegmentDetailInfo>, ErrorCode>
WrappedMasterService::GetSegmentsDetailForAdmin() {
    return master_service_.GetSegmentsDetail();
}

tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode>
WrappedMasterService::QuerySegmentForAdmin(const std::string& segment) {
    return master_service_.QuerySegments(segment);
}

tl::expected<void, ErrorCode> WrappedMasterService::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading) {
    ScopedVLogTimer timer(1, "MountLocalDiskSegment");
    timer.LogRequest("action=mount_local_disk_segment");
    LOG(INFO) << "Mount local disk segment with client id is : " << client_id
              << ", enable offloading is: " << enable_offloading;
    auto result =
        master_service_.MountLocalDiskSegment(client_id, enable_offloading);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountLocalDiskSegment(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "UnmountLocalDiskSegment");
    timer.LogRequest("action=unmount_local_disk_segment");
    LOG(INFO) << "Unmount local disk segment with client id is : " << client_id;
    auto result = master_service_.UnmountLocalDiskSegment(client_id);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode>
WrappedMasterService::ReportInvalidReplicaEndpoints(
    const std::vector<std::string>& endpoints) {
    ScopedVLogTimer timer(1, "ReportInvalidReplicaEndpoints");
    timer.LogRequest("action=report_invalid_replica_endpoints, count=",
                     endpoints.size());
    auto result = master_service_.ReportInvalidReplicaEndpoints(endpoints);

    timer.LogResponseExpected(result);
    return result;
}
tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
WrappedMasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                             bool enable_offloading) {
    ScopedVLogTimer timer(1, "OffloadObjectHeartbeat");
    timer.LogRequest("action=offload_object_heartbeat");
    auto result =
        master_service_.OffloadObjectHeartbeat(client_id, enable_offloading);
    return result;
}

tl::expected<bool, ErrorCode> WrappedMasterService::PollRemoveAll(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "PollRemoveAll");
    timer.LogRequest("client_id=", client_id);
    auto result = master_service_.PollRemoveAll(client_id);
    timer.LogResponse("should_remove_all=",
                      result.has_value() ? result.value() : false);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::ReportSsdCapacity(
    const UUID& client_id, int64_t ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "ReportSsdCapacity");
    timer.LogRequest("client_id=", client_id,
                     ", ssd_total_capacity_bytes=", ssd_total_capacity_bytes);
    return master_service_.ReportSsdCapacity(client_id,
                                             ssd_total_capacity_bytes);
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    ScopedVLogTimer timer(1, "NotifyOffloadSuccess");
    timer.LogRequest("action=notify_offload_success");

    for (const auto& task : tasks) {
        auto tenant_id =
            ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                       ? std::string_view(task.tenant_id)
                                       : TenantId::kDefaultValue);
        if (!tenant_id) {
            auto result = tl::expected<void, ErrorCode>(
                tl::make_unexpected(tenant_id.error()));
            timer.LogResponseExpected(result);
            return result;
        }
    }

    auto result =
        master_service_.NotifyOffloadSuccess(client_id, tasks, metadatas);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetOffloadEndpoints() {
    ScopedVLogTimer timer(1, "GetOffloadEndpoints");
    timer.LogRequest("action=get_offload_endpoints");

    auto result = master_service_.GetOffloadEndpoints();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
WrappedMasterService::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "PromotionObjectHeartbeat");
    timer.LogRequest("action=promotion_object_heartbeat");
    return master_service_.PromotionObjectHeartbeat(client_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::RegisterPrefetchTask(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RegisterPrefetchTask");
    timer.LogRequest("action=register_prefetch_task");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.RegisterPrefetchTask(client_id, key,
                                                        resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<RemoveTaskItem>, ErrorCode>
WrappedMasterService::RemoveObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "RemoveObjectHeartbeat");
    timer.LogRequest("action=remove_heartbeat");
    return master_service_.RemoveObjectHeartbeat(client_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::AckRemoveObjectHeartbeat(
    const UUID& client_id, const std::vector<RemoveTaskItem>& tasks) {
    ScopedVLogTimer timer(1, "AckRemoveObjectHeartbeat");
    timer.LogRequest("action=ack_remove_heartbeat");
    return master_service_.AckRemoveObjectHeartbeat(client_id, tasks);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
WrappedMasterService::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments) {
    ScopedVLogTimer timer(1, "PromotionAllocStart");
    timer.LogRequest("action=promotion_alloc_start");
    auto result = WithWriteTenant(
        tenant_id, master_service_.IsTenantQuotaEnabled(),
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.PromotionAllocStart(
                client_id, key, resolved_tenant_id, size, preferred_segments);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionSuccess");
    timer.LogRequest("action=notify_promotion_success");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionSuccess(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionFailure");
    timer.LogRequest("action=notify_promotion_failure");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionFailure(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<int, ErrorCode> WrappedMasterService::GetDfsShardCount() const {
    return master_service_.GetDfsShardCount();
}

tl::expected<int, ErrorCode> WrappedMasterService::ExpandDfsShards(
    int shard_count) {
    return master_service_.ExpandDfsShards(shard_count);
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return master_service_.CreateDrainJob(request);
}

tl::expected<QueryJobResponse, ErrorCode> WrappedMasterService::QueryDrainJob(
    const UUID& job_id) {
    return master_service_.QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::CancelDrainJob(
    const UUID& job_id) {
    return master_service_.CancelDrainJob(job_id);
}

tl::expected<SegmentStatus, ErrorCode> WrappedMasterService::QuerySegmentStatus(
    const std::string& segment_name) {
    return master_service_.QuerySegmentStatus(segment_name);
}

tl::expected<SegmentStatus, ErrorCode>
WrappedMasterService::QuerySegmentStatusById(const UUID& segment_id) {
    return master_service_.QuerySegmentStatusById(segment_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::SetSegmentStatus(
    const std::string& segment_name, SegmentStatus status) {
    return master_service_.SetSegmentStatus(segment_name, status);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::BeginWeightImport(const BeginWeightImportRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.BeginWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::CommitWeightImport(
    const CommitWeightImportRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.CommitWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::AbortWeightImport(const AbortWeightImportRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.AbortWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionView>
WrappedMasterService::GetWeightRevision(const GetWeightRevisionRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.GetWeightRevision(bound);
        });
}

WeightMetadataStore::Result<ListWeightRevisionsResponse>
WrappedMasterService::ListWeightRevisions(
    const ListWeightRevisionsRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.ListWeightRevisions(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionLease>
WrappedMasterService::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.AcquireWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionLease>
WrappedMasterService::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.RenewWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<void>
WrappedMasterService::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.ReleaseWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<WeightResidencyOperation>
WrappedMasterService::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.StartWeightResidencyOperation(bound);
        });
}

WeightMetadataStore::Result<WeightResidencyOperation>
WrappedMasterService::QueryWeightOperation(
    const QueryWeightOperationRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.QueryWeightOperation(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.DeleteWeightRevision(bound);
        });
}

bool WrappedMasterService::KvEventsEnabled() const {
    return master_service_.KvEventsEnabled();
}

KvEventPublisher::Stats WrappedMasterService::GetKvEventStats() const {
    return master_service_.GetKvEventStats();
}

tl::expected<void, ErrorCode> WrappedMasterService::RestoreFromStandby(
    const std::vector<StandbyObjectEntry>& objects,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments,
    const WeightMetadataSnapshot& weight_metadata,
    const std::vector<vsegment::PartitionVSegmentSnapshot>&
        vsegment_partitions) {
    return master_service_.RestoreFromStandbySnapshot(
        objects, initial_oplog_sequence_id, segments, weight_metadata,
        vsegment_partitions);
}

tl::expected<void, ErrorCode>
WrappedMasterService::RestoreFromBatchOpLogPromotion(
    const BatchOpLogPromotionHandoff& handoff, size_t chunk_object_count) {
    return master_service_.RestoreFromBatchOpLogPromotion(handoff,
                                                          chunk_object_count);
}

tl::expected<void, ErrorCode>
WrappedMasterService::RestoreFromBatchOpLogPromotion(
    const StandbyMetadataStore& metadata_store, DurablePrefix applied_cursor,
    const std::vector<StandbySegmentInfo>& segments, ReplicaID max_replica_id,
    size_t chunk_object_count,
    const std::vector<vsegment::PartitionVSegmentSnapshot>&
        vsegment_partitions) {
    return master_service_.RestoreFromBatchOpLogPromotion(
        metadata_store, applied_cursor, segments, max_replica_id,
        chunk_object_count, vsegment_partitions);
}

tl::expected<bool, ErrorCode> WrappedMasterService::TrySelfRecoverFromOpLog() {
    return master_service_.TrySelfRecoverFromOpLog();
}

ErrorCode WrappedMasterService::AdoptMaterializeFromDeadOwner(
    const std::string& source_id, bool& stream_present) {
    return master_service_.AdoptMaterializeFromDeadOwner(source_id,
                                                         stream_present);
}

void WrappedMasterService::SetCvmLeaseId(EtcdLeaseId lease_id) {
    master_service_.SetCvmLeaseId(lease_id);
}

void WrappedMasterService::SetCvmController(cvm::CvmController* controller) {
    master_service_.SetCvmController(controller);
}

void WrappedMasterService::SetVSegmentAutoPlanPolicy(
    const vsegment::VSegmentUserPolicy& policy) {
    master_service_.SetVSegmentAutoPlanPolicy(policy);
}

ErrorCode WrappedMasterService::StartSlotOwnerHeartbeat() {
    return master_service_.StartSlotOwnerHeartbeat();
}

void WrappedMasterService::StopSlotOwnerHeartbeat() {
    master_service_.StopSlotOwnerHeartbeat();
}

ErrorCode WrappedMasterService::StartInterMasterRpc() {
    return master_service_.StartInterMasterRpc();
}

void WrappedMasterService::StopInterMasterRpc() {
    master_service_.StopInterMasterRpc();
}

uint32_t WrappedMasterService::GetOwnedSlotCount() const {
    return master_service_.GetOwnedSlotCount();
}

// Keep the implementation and its forwarding wrapper in the same
// translation unit so the shared library always emits the implementation
// with its caller.
std::string MasterService::GetVSegmentStatusLogLine() const {
    std::ostringstream os;
    os << "VSegment Status: enabled=" << (vsegment_service_ ? 1 : 0);
    if (vsegment_service_) {
        const auto& snapshot = vsegment_service_->quota_snapshot();
        os << ", generation=" << snapshot.config_generation
           << ", profiles=" << snapshot.profile_specs.size()
           << ", partitions_installed="
           // PartitionCount/VSegmentCount take the manager lock internally;
           // the snapshot reference is a lock-free view.
           << vsegment_service_->PartitionCount()
           << ", vsegments=" << vsegment_service_->VSegmentCount()
           << " | pools=";
        bool first_pool = true;
        for (const auto& profile : snapshot.profile_specs) {
            if (!first_pool) os << "; ";
            first_pool = false;
            // 成员数取 partition "0" 在该 profile 下的配额 extent 数
            // （所有 partition 的成员集合相同）。
            size_t member_count = 0;
            for (const auto& quota : snapshot.quotas) {
                if (quota.partition_id == "0" &&
                    quota.profile_name == profile.name) {
                    member_count = quota.extents.size();
                    break;
                }
            }
            os << profile.name << ":members=" << member_count
               << ",medium=" << profile.required_medium;
        }
    }
    return os.str();
}

std::string WrappedMasterService::GetVSegmentStatusLogLine() const {
    return master_service_.GetVSegmentStatusLogLine();
}

std::string MasterService::GetVSegmentStorageLogLine() const {
    // No capacity line when vsegment is disabled; the status line already
    // reports enabled=0.
    if (!vsegment_service_) return std::string();
    const auto& metrics = vsegment::VSegmentMetrics::Instance();
    std::ostringstream os;
    os << "VSegment Storage: " << byte_size_to_string(metrics.allocated_bytes())
       << " / " << byte_size_to_string(metrics.total_capacity_bytes()) << " ("
       << std::fixed << std::setprecision(1) << metrics.used_ratio() * 100.0
       << "%), available " << byte_size_to_string(metrics.available_bytes())
       << ", formed " << byte_size_to_string(metrics.formed_capacity_bytes())
       << ", quota " << byte_size_to_string(metrics.quota_bytes())
       << ", segments "
       // Total capacity of the mounted memory segments. quota is the range
       // vsegment may carve out, so it cannot stand in for this value.
       << byte_size_to_string(
              MasterMetricManager::instance().get_total_mem_capacity());
    return os.str();
}

std::string WrappedMasterService::GetVSegmentStorageLogLine() const {
    return master_service_.GetVSegmentStorageLogLine();
}

tl::expected<InterMasterHandshakeResponse, ErrorCode>
WrappedMasterService::InterMasterHandshake() {
    return execute_rpc(
        "InterMasterHandshake",
        [&]() -> tl::expected<InterMasterHandshakeResponse, ErrorCode> {
            InterMasterHandshakeResponse resp;
            resp.master_id = master_service_.master_id();
            resp.lease_id = master_service_.cvm_lease_id();
            resp.owned_slot_count = master_service_.GetOwnedSlotCount();
            resp.version = GetMooncakeStoreVersion();
            return resp;
        },
        [&](auto& timer) {
            timer.LogRequest("self=", master_service_.master_id());
        },
        [] {}, [] {});
}

tl::expected<SnapshotObjectSlice, ErrorCode>
WrappedMasterService::InterMasterReadStreamSnapshot(
    const std::string& cluster, const std::string& source_id,
    const std::string& key, uint64_t offset, uint64_t length) {
    return master_service_.ReadStreamSnapshot(cluster, source_id, key, offset,
                                              length);
}

tl::expected<bool, ErrorCode>
WrappedMasterService::InterMasterRetainStreamSnapshots(
    const std::string& cluster, const std::string& source_id,
    const std::string& token, const std::string& latest,
    const std::string& fallback) {
    return master_service_.RetainStreamSnapshots(cluster, source_id, token,
                                                 latest, fallback);
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::InterMasterAllocateReplicas(
    const std::string& tenant_id, const std::string& key, uint64_t slice_length,
    uint64_t replica_num, const std::vector<std::string>& preferred_segments,
    uint64_t allocation_token) {
    return execute_rpc(
        "InterMasterAllocateReplicas",
        [&] {
            return master_service_.InterMasterAllocateReplicas(
                tenant_id, key, slice_length, replica_num, preferred_segments,
                allocation_token);
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", slice_length=", slice_length,
                             ", replica_num=", replica_num);
        },
        [] {}, [] {});
}

tl::expected<bool, ErrorCode> WrappedMasterService::InterMasterFreeReplicas(
    const std::string& tenant_id, const std::string& key,
    uint64_t allocation_token) {
    return execute_rpc(
        "InterMasterFreeReplicas",
        [&] {
            return master_service_.InterMasterFreeReplicas(tenant_id, key,
                                                           allocation_token);
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::InterMasterGetReplicaList(const std::string& key,
                                                const std::string& tenant_id) {
    return execute_rpc(
        "InterMasterGetReplicaList",
        [&] {
            return master_service_.InterMasterGetReplicaList(key, tenant_id);
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::InterMasterBatchGetReplicaList(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "InterMasterBatchGetReplicaList");
    timer.LogRequest("keys_count=", keys.size());
    // This master is the slot owner for `keys` (peer trust), so its
    // vsegment service can resolve the layouts. The table rides on the
    // first successful per-key response (a batch envelope would change the
    // wire type).
    auto results =
        master_service_.InterMasterBatchGetReplicaList(keys, tenant_id);
    std::vector<std::pair<std::string, std::string>> vsegments;
    for (const auto& result : results) {
        if (!result) continue;
        for (const auto& replica : result->replicas) {
            if (!replica.is_vsegment_replica()) continue;
            const auto& descriptor = replica.get_vsegment_descriptor();
            vsegments.emplace_back(descriptor.partition_id,
                                   descriptor.vsegment_id);
        }
    }
    if (!vsegments.empty()) {
        auto layouts = master_service_.BuildVSegmentLayoutTable(vsegments);
        AttachVSegmentLayoutTableToFirstSuccess(results, std::move(layouts));
    }
    return results;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::InterMasterPutStart(const UUID& client_id,
                                          const std::string& key,
                                          const std::string& tenant_id,
                                          uint64_t slice_length,
                                          const ReplicateConfig& config) {
    return execute_rpc(
        "InterMasterPutStart", PerfKey::MASTER_RPC_PUT_START,
        [&] {
            return master_service_.InterMasterPutStart(
                client_id, key, tenant_id, slice_length, config);
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [] {}, [] {});
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::InterMasterUpsertStart(const UUID& client_id,
                                             const std::string& key,
                                             const std::string& tenant_id,
                                             uint64_t slice_length,
                                             const ReplicateConfig& config) {
    return execute_rpc(
        "InterMasterUpsertStart", PerfKey::MASTER_RPC_UPSERT_START,
        [&] {
            return master_service_.InterMasterUpsertStart(
                client_id, key, tenant_id, slice_length, config);
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [] {}, [] {});
}

tl::expected<SlotMetadataExport, ErrorCode>
WrappedMasterService::InterMasterExportSlot(
    uint16_t slot, const std::string& requester_master_id) {
    return execute_rpc(
        "InterMasterExportSlot",
        [&] {
            return master_service_.InterMasterExportSlot(slot,
                                                         requester_master_id);
        },
        [&](auto& timer) {
            timer.LogRequest("slot=", slot,
                             ", requester=", requester_master_id);
        },
        [] {}, [] {});
}

tl::expected<bool, ErrorCode> WrappedMasterService::InterMasterAckSlotImported(
    uint16_t slot, const std::string& importer_master_id) {
    return execute_rpc(
        "InterMasterAckSlotImported",
        [&] {
            return master_service_.InterMasterAckSlotImported(
                slot, importer_master_id);
        },
        [&](auto& timer) {
            timer.LogRequest("slot=", slot, ", importer=", importer_master_id);
        },
        [] {}, [] {});
}

tl::expected<std::vector<SlotMetadataExport>, ErrorCode>
WrappedMasterService::InterMasterExportSlotBatch(
    uint16_t first_slot, uint16_t last_slot,
    const std::string& requester_master_id) {
    return execute_rpc(
        "InterMasterExportSlotBatch",
        [&] {
            return master_service_.InterMasterExportSlotBatch(
                first_slot, last_slot, requester_master_id);
        },
        [&](auto& timer) {
            timer.LogRequest("range=[", first_slot, ",", last_slot,
                             "], requester=", requester_master_id);
        },
        [] {}, [] {});
}

tl::expected<std::vector<SlotMetadataExport>, ErrorCode>
WrappedMasterService::InterMasterExportSlotBatchGated(
    uint16_t first_slot, uint16_t last_slot,
    const std::string& requester_master_id) {
    return execute_rpc(
        "InterMasterExportSlotBatchGated",
        [&] {
            return master_service_.InterMasterExportSlotBatchGated(
                first_slot, last_slot, requester_master_id);
        },
        [&](auto& timer) {
            timer.LogRequest("range=[", first_slot, ",", last_slot,
                             "], requester=", requester_master_id);
        },
        [] {}, [] {});
}

tl::expected<bool, ErrorCode>
WrappedMasterService::InterMasterAckSlotRangeImported(
    uint16_t first_slot, uint16_t last_slot,
    const std::string& importer_master_id) {
    return execute_rpc(
        "InterMasterAckSlotRangeImported",
        [&] {
            return master_service_.InterMasterAckSlotRangeImported(
                first_slot, last_slot, importer_master_id);
        },
        [&](auto& timer) {
            timer.LogRequest("range=[", first_slot, ",", last_slot,
                             "], importer=", importer_master_id);
        },
        [] {}, [] {});
}

namespace {

template <auto... Methods>
void RegisterPooledHandlers(coro_rpc::coro_rpc_server& server,
                            WrappedMasterService& service,
                            RpcWorkerPool* worker_pool) {
    if (worker_pool == nullptr) {
        server.register_handler<Methods...>(&service);
        return;
    }
    (worker_pool->Register<Methods>(server, service), ...);
}

}  // namespace

void RegisterRpcService(coro_rpc::coro_rpc_server& server,
                        WrappedMasterService& wrapped_master_service,
                        RpcWorkerPool* worker_pool) {
    server.register_handler<&store::GatherReadDirectory::Publish,
                            &store::GatherReadDirectory::Resolve>(
        &wrapped_master_service.gather_directory);
    server.register_handler<&WrappedMasterService::Ping,
                            &WrappedMasterService::ServiceReady>(
        &wrapped_master_service);
    RegisterPooledHandlers<
        &WrappedMasterService::AckRemoveObjectHeartbeat,
        &WrappedMasterService::GetAllSegmentsForAdmin,
        &WrappedMasterService::GetOffloadEndpoints,
        &WrappedMasterService::InterMasterAckSlotImported,
        &WrappedMasterService::InterMasterAckSlotRangeImported,
        &WrappedMasterService::InterMasterAllocateReplicas,
        &WrappedMasterService::InterMasterBatchGetReplicaList,
        &WrappedMasterService::InterMasterExportSlot,
        &WrappedMasterService::InterMasterExportSlotBatch,
        &WrappedMasterService::InterMasterExportSlotBatchGated,
        &WrappedMasterService::InterMasterFreeReplicas,
        &WrappedMasterService::InterMasterGetReplicaList,
        &WrappedMasterService::InterMasterHandshake,
        &WrappedMasterService::InterMasterReadStreamSnapshot,
        &WrappedMasterService::InterMasterRetainStreamSnapshots,
        &WrappedMasterService::InterMasterPutStart,
        &WrappedMasterService::InterMasterUpsertStart,
        &WrappedMasterService::RemoveObjectHeartbeat,
        &WrappedMasterService::ReportInvalidReplicaEndpoints,
        &WrappedMasterService::VSegmentPutEnd,
        &WrappedMasterService::VSegmentPutRevoke,
        &WrappedMasterService::VSegmentPutStart,
        &WrappedMasterService::ExistKey, &WrappedMasterService::ProbeKey,
        &WrappedMasterService::BatchQueryIp,
        &WrappedMasterService::BatchReplicaClear,
        &WrappedMasterService::GetReplicaListByRegex,
        &WrappedMasterService::GetReplicaList,
        &WrappedMasterService::BatchGetReplicaList,
        &WrappedMasterService::PutStart, &WrappedMasterService::PutEnd,
        &WrappedMasterService::PutRevoke, &WrappedMasterService::BatchPutStart,
        &WrappedMasterService::BatchPutEnd,
        &WrappedMasterService::BatchPutRevoke,
        &WrappedMasterService::UpsertStart, &WrappedMasterService::UpsertEnd,
        &WrappedMasterService::UpsertRevoke,
        &WrappedMasterService::BatchUpsertStart,
        &WrappedMasterService::BatchUpsertEnd,
        &WrappedMasterService::BatchUpsertRevoke, &WrappedMasterService::Remove,
        &WrappedMasterService::RemoveByRegex, &WrappedMasterService::RemoveAll,
        &WrappedMasterService::BatchRemove, &WrappedMasterService::MountSegment,
        &WrappedMasterService::MountNoFSegment,
        &WrappedMasterService::ReMountSegment,
        &WrappedMasterService::ReMountNoFSegment,
        &WrappedMasterService::UnmountSegment,
        &WrappedMasterService::GracefulUnmountSegment,
        &WrappedMasterService::UnmountNoFSegment,
        &WrappedMasterService::GetAllNoFSegments,
        &WrappedMasterService::GetNoFSegmentsByName,
        &WrappedMasterService::GetFsdir,
        &WrappedMasterService::QuerySegmentStatus,
        &WrappedMasterService::QuerySegmentStatusById,
        &WrappedMasterService::GetStorageConfig,
        &WrappedMasterService::BatchExistKey,
        &WrappedMasterService::BatchProbeKey,
        &WrappedMasterService::MountLocalDiskSegment,
        &WrappedMasterService::UnmountLocalDiskSegment,
        &WrappedMasterService::OffloadObjectHeartbeat,
        &WrappedMasterService::ReportSsdCapacity,
        &WrappedMasterService::NotifyOffloadSuccess,
        &WrappedMasterService::PromotionObjectHeartbeat,
        &WrappedMasterService::PromotionAllocStart,
        &WrappedMasterService::NotifyPromotionSuccess,
        &WrappedMasterService::NotifyPromotionFailure,
        &WrappedMasterService::CopyStart,
        &WrappedMasterService::DynamicReplicaCopyStart,
        &WrappedMasterService::CopyEnd,
        &WrappedMasterService::DynamicReplicaCopyEnd,
        &WrappedMasterService::CopyRevoke,
        &WrappedMasterService::DynamicReplicaCopyRevoke,
        &WrappedMasterService::MoveStart, &WrappedMasterService::MoveEnd,
        &WrappedMasterService::MoveRevoke,
        &WrappedMasterService::EvictDiskReplica,
        &WrappedMasterService::EvictDiskReplicaIfCurrent,
        &WrappedMasterService::BatchEvictDiskReplica,
        &WrappedMasterService::PollRemoveAll,
        &WrappedMasterService::CreateCopyTask,
        &WrappedMasterService::CreateMoveTask, &WrappedMasterService::QueryTask,
        &WrappedMasterService::FetchTasks,
        &WrappedMasterService::MarkTaskToComplete,
        &WrappedMasterService::BeginWeightImport,
        &WrappedMasterService::CommitWeightImport,
        &WrappedMasterService::AbortWeightImport,
        &WrappedMasterService::GetWeightRevision,
        &WrappedMasterService::ListWeightRevisions,
        &WrappedMasterService::AcquireWeightRevisionLease,
        &WrappedMasterService::RenewWeightRevisionLease,
        &WrappedMasterService::ReleaseWeightRevisionLease,
        &WrappedMasterService::StartWeightResidencyOperation,
        &WrappedMasterService::QueryWeightOperation,
        &WrappedMasterService::DeleteWeightRevision>(
        server, wrapped_master_service, worker_pool);
    auto& cfm = wrapped_master_service.CfmRpcEndpoint();
    server.register_handler<&io_pattern::CfmRpcService::Send>(&cfm);
    // The prefetch additions stay individual registrations on top of the
    // pool: read-only replica queries (no lease, no promotion-on-hit, no
    // metrics) and the prefetch task RPC. Purely additive for old peers.
    server.register_handler<
        &mooncake::WrappedMasterService::GetReplicaListForAdmin>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchGetReplicaListForAdmin>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::RegisterPrefetchTask>(
        &wrapped_master_service);
}

}  // namespace mooncake
