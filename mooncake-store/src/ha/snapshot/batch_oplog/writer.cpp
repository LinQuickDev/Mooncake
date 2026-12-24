#include "ha/snapshot/batch_oplog/writer.h"

#include <utility>
#include <vector>

#include <glog/logging.h>

#include "crc32c.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "hot_standby_service.h"

#include "ha_metric_manager.h"

namespace mooncake {

namespace {

tl::expected<void, std::string> VerifyObject(SnapshotObjectStore& object_store,
                                             const std::string& key,
                                             uint64_t expected_size,
                                             uint32_t expected_crc32c) {
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return tl::make_unexpected("Failed to inspect snapshot object " + key +
                                   ": " + inspection.error());
    }
    if (inspection->stored_size != expected_size) {
        return tl::make_unexpected("Snapshot object size mismatch: " + key);
    }
    if (inspection->crc32c) {
        if (*inspection->crc32c != expected_crc32c) {
            return tl::make_unexpected("Snapshot object CRC32C mismatch: " +
                                       key);
        }
        return {};
    }

    std::vector<uint8_t> downloaded;
    auto download = object_store.DownloadBuffer(key, downloaded);
    if (!download) {
        return tl::make_unexpected("Failed to read back snapshot object " +
                                   key + ": " + download.error());
    }
    if (downloaded.size() != expected_size ||
        Crc32cValue(downloaded.data(), downloaded.size()) != expected_crc32c) {
        return tl::make_unexpected("Snapshot object readback mismatch: " + key);
    }
    return {};
}

}  // namespace

tl::expected<std::string, std::string> BatchOpLogSnapshotWriter::Write(
    HotStandbyService& standby, BatchOpLogSnapshotCapture& capture,
    const std::string& snapshot_root, const std::string& snapshot_id,
    size_t chunk_object_count, int64_t created_at_ms) {
    return WriteImpl(
        capture.last_included_seq, capture.last_included_batch_id,
        capture.producer_view_version, capture.segments,
        capture.weight_metadata, capture.object_storage,
        capture.vsegment_partitions, snapshot_root, snapshot_id,
        chunk_object_count, created_at_ms,
        [&standby, &capture](size_t count,
                             std::vector<StandbyObjectEntry>& out) {
            return standby.CopyNextBatchOpLogSnapshotChunk(count, capture, out);
        },
        [&capture] { return capture.done(); },
        [&standby, &capture] { standby.EndBatchOpLogSnapshotCapture(capture); },
        {});
}

tl::expected<std::string, std::string>
BatchOpLogSnapshotWriter::WriteMaterialized(
    const BatchOpLogSnapshotMaterializedData& data,
    const std::string& snapshot_root, const std::string& snapshot_id,
    size_t chunk_object_count, int64_t created_at_ms,
    std::function<bool(size_t, std::vector<StandbyObjectEntry>&)> next_chunk,
    std::function<bool()> chunk_done, std::function<bool()> cancelled) {
    return WriteImpl(
        data.last_included_seq, data.last_included_batch_id,
        data.producer_view_version, data.segments, data.weight_metadata,
        data.object_storage, data.vsegment_partitions, snapshot_root,
        snapshot_id, chunk_object_count, created_at_ms, next_chunk, chunk_done,
        [] {}, cancelled);
}

tl::expected<std::string, std::string> BatchOpLogSnapshotWriter::WriteImpl(
    uint64_t last_included_seq, uint64_t last_included_batch_id,
    ViewVersionId producer_view_version,
    const std::vector<StandbySegmentInfo>& segments,
    const WeightMetadataSnapshot& weight_metadata,
    const ObjectReplicaSnapshot& object_storage,
    const std::vector<vsegment::PartitionVSegmentSnapshot>& vsegment_partitions,
    const std::string& snapshot_root, const std::string& snapshot_id,
    size_t chunk_object_count, int64_t created_at_ms,
    const std::function<bool(size_t, std::vector<StandbyObjectEntry>&)>&
        next_chunk,
    const std::function<bool()>& chunk_done,
    const std::function<void()>& end_capture,
    const std::function<bool()>& cancelled) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Upload);
    bool capture_active = true;
    bool candidate_touched = false;
    const std::string prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(snapshot_root, snapshot_id);

    auto end_capture_once = [&] {
        if (capture_active) {
            end_capture();
            capture_active = false;
        }
    };
    auto fail =
        [&](std::string error) -> tl::expected<std::string, std::string> {
        end_capture_once();
        if (candidate_touched) {
            auto cleanup = object_store_.DeleteObjectsWithPrefix(prefix);
            if (!cleanup) {
                LOG(WARNING) << "Failed to clean snapshot candidate " << prefix
                             << ": " << cleanup.error();
            }
        }
        return tl::make_unexpected(std::move(error));
    };

    const std::string expected_id_prefix =
        std::to_string(last_included_batch_id) + "-";
    if (prefix.empty() || !snapshot_id.starts_with(expected_id_prefix) ||
        (last_included_seq == 0) != (last_included_batch_id == 0) ||
        producer_view_version < 0 || chunk_object_count == 0 ||
        created_at_ms < 0 || !next_chunk || !chunk_done) {
        return fail("Invalid batch OpLog snapshot writer arguments");
    }

    std::vector<std::string> existing;
    auto list = object_store_.ListObjectsWithPrefix(prefix, existing);
    if (!list) {
        return fail("Failed to check snapshot candidate prefix: " +
                    list.error());
    }
    if (!existing.empty()) {
        return fail("Snapshot candidate prefix already exists: " + prefix);
    }

    ha::BatchOpLogSnapshotManifest manifest;
    const bool has_weight_state = weight_metadata != WeightMetadataSnapshot{} ||
                                  object_storage.target.has_value();
    const bool has_vsegment_state = !vsegment_partitions.empty();
    if (has_weight_state) {
        manifest.schema_version = ha::kBatchOpLogWeightSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogWeightSnapshotFormat;
    }
    if (object_storage.target) {
        manifest.schema_version = ha::kBatchOpLogObjectSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogObjectSnapshotFormat;
    }
    if (has_vsegment_state) {
        // v4 is a superset of v3: weight and object sections stay optional.
        manifest.schema_version = ha::kBatchOpLogVSegmentSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogVSegmentSnapshotFormat;
    }
    manifest.snapshot_id = snapshot_id;
    manifest.last_included_seq = last_included_seq;
    manifest.last_included_batch_id = last_included_batch_id;
    manifest.producer_view_version = producer_view_version;

    const std::string segments_key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(snapshot_root, snapshot_id);
    auto encoded_segments = EncodeBatchOpLogSnapshotSegments(segments);
    manifest.segments = {
        .key = segments_key,
        .stored_size = encoded_segments.size(),
        .crc32c = Crc32cValue(encoded_segments.data(), encoded_segments.size()),
    };
    candidate_touched = true;
    auto upload = object_store_.UploadBuffer(segments_key, encoded_segments);
    if (!upload) {
        return fail("Failed to upload snapshot segments: " + upload.error());
    }
    std::vector<uint8_t>().swap(encoded_segments);

    if (has_weight_state) {
        const std::string weights_key =
            ha::BuildBatchOpLogSnapshotWeightMetadataKey(snapshot_root,
                                                         snapshot_id);
        auto weights = EncodeBatchOpLogSnapshotWeightMetadata(weight_metadata);
        manifest.weight_metadata = ha::BatchOpLogSnapshotObjectDescriptor{
            .key = weights_key,
            .stored_size = weights.size(),
            .crc32c = Crc32cValue(weights.data(), weights.size()),
        };
        upload = object_store_.UploadBuffer(weights_key, weights);
        if (!upload) {
            return fail("Failed to upload snapshot weight metadata: " +
                        upload.error());
        }
        std::vector<uint8_t>().swap(weights);
    }

    if (object_storage.target) {
        auto bytes =
            struct_pack::serialize<std::vector<uint8_t>>(object_storage);
        const auto key = ha::BuildBatchOpLogSnapshotObjectStorageKey(
            snapshot_root, snapshot_id);
        manifest.object_storage = ha::BatchOpLogSnapshotObjectDescriptor{
            .key = key,
            .stored_size = bytes.size(),
            .crc32c = Crc32cValue(bytes.data(), bytes.size())};
        upload = object_store_.UploadBuffer(key, bytes);
        if (!upload)
            return fail("Failed to upload object storage state: " +
                        upload.error());
    }

    if (has_vsegment_state) {
        const std::string vsegments_key =
            ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(snapshot_root,
                                                             snapshot_id);
        auto vsegments =
            EncodeBatchOpLogSnapshotVSegmentPartitions(vsegment_partitions);
        manifest.vsegment_partitions = ha::BatchOpLogSnapshotObjectDescriptor{
            .key = vsegments_key,
            .stored_size = vsegments.size(),
            .crc32c = Crc32cValue(vsegments.data(), vsegments.size()),
        };
        upload = object_store_.UploadBuffer(vsegments_key, vsegments);
        if (!upload) {
            return fail("Failed to upload snapshot vsegment partitions: " +
                        upload.error());
        }
        std::vector<uint8_t>().swap(vsegments);
    }

    uint64_t chunk_index = 0;
    while (!chunk_done()) {
        if (cancelled && cancelled()) {
            return fail("Batch OpLog snapshot write cancelled");
        }
        std::vector<StandbyObjectEntry> objects;
        if (!next_chunk(chunk_object_count, objects)) {
            return fail("Batch OpLog snapshot capture was cancelled");
        }
        if (objects.empty()) {
            return fail("Batch OpLog snapshot capture returned an empty chunk");
        }

        const size_t object_count = objects.size();
        auto encoded = EncodeBatchOpLogSnapshotObjectChunk(chunk_index,
                                                           std::move(objects));
        const std::string key = ha::BuildBatchOpLogSnapshotObjectChunkKey(
            snapshot_root, snapshot_id, chunk_index);
        ha::BatchOpLogSnapshotChunkDescriptor descriptor{
            .chunk_index = chunk_index,
            .key = key,
            .object_count = object_count,
            .stored_size = encoded.size(),
            .crc32c = Crc32cValue(encoded.data(), encoded.size()),
        };
        upload = object_store_.UploadBuffer(key, encoded);
        if (!upload) {
            return fail("Failed to upload snapshot object chunk: " +
                        upload.error());
        }
        manifest.object_chunks.push_back(std::move(descriptor));
        ++chunk_index;
    }
    end_capture_once();

    auto verify =
        VerifyObject(object_store_, manifest.segments.key,
                     manifest.segments.stored_size, manifest.segments.crc32c);
    if (!verify) {
        return fail(std::move(verify.error()));
    }
    if (manifest.object_storage) {
        const auto& objects = *manifest.object_storage;
        verify = VerifyObject(object_store_, objects.key, objects.stored_size,
                              objects.crc32c);
        if (!verify) return fail(std::move(verify.error()));
    }
    if (manifest.weight_metadata) {
        verify = VerifyObject(object_store_, manifest.weight_metadata->key,
                              manifest.weight_metadata->stored_size,
                              manifest.weight_metadata->crc32c);
        if (!verify) {
            return fail(std::move(verify.error()));
        }
    }
    if (manifest.vsegment_partitions) {
        verify = VerifyObject(object_store_,
                              manifest.vsegment_partitions->key,
                              manifest.vsegment_partitions->stored_size,
                              manifest.vsegment_partitions->crc32c);
        if (!verify) {
            return fail(std::move(verify.error()));
        }
    }
    for (const auto& chunk : manifest.object_chunks) {
        verify = VerifyObject(object_store_, chunk.key, chunk.stored_size,
                              chunk.crc32c);
        if (!verify) {
            return fail(std::move(verify.error()));
        }
    }

    const std::string manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(snapshot_root, snapshot_id);
    const std::string manifest_json =
        ha::EncodeBatchOpLogSnapshotManifest(manifest);
    const uint32_t manifest_crc32c =
        Crc32cValue(manifest_json.data(), manifest_json.size());
    upload = object_store_.UploadString(manifest_key, manifest_json);
    if (!upload) {
        return fail("Failed to upload snapshot manifest: " + upload.error());
    }
    verify = VerifyObject(object_store_, manifest_key, manifest_json.size(),
                          manifest_crc32c);
    if (!verify) {
        return fail(std::move(verify.error()));
    }

    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.schema_version = manifest.schema_version;
    descriptor.snapshot_format = manifest.snapshot_format;
    descriptor.snapshot_id = snapshot_id;
    descriptor.last_included_seq = last_included_seq;
    descriptor.last_included_batch_id = last_included_batch_id;
    descriptor.producer_view_version = producer_view_version;
    descriptor.manifest_key = manifest_key;
    descriptor.manifest_size = manifest_json.size();
    descriptor.manifest_crc32c = manifest_crc32c;
    descriptor.created_at_ms = created_at_ms;

    const std::string descriptor_json =
        ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
    const std::string descriptor_key =
        ha::BuildBatchOpLogSnapshotDescriptorKey(snapshot_root, snapshot_id);
    upload = object_store_.UploadString(descriptor_key, descriptor_json);
    if (!upload) {
        return fail("Failed to upload snapshot descriptor: " + upload.error());
    }
    verify = VerifyObject(
        object_store_, descriptor_key, descriptor_json.size(),
        Crc32cValue(descriptor_json.data(), descriptor_json.size()));
    if (!verify) {
        return fail(std::move(verify.error()));
    }
    uint64_t chunk_bytes = 0;
    for (const auto& chunk : manifest.object_chunks)
        chunk_bytes += chunk.stored_size;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.chunk_count = manifest.object_chunks.size();
        metrics.chunk_bytes = chunk_bytes;
        metrics.snapshot_bytes =
            metrics.chunk_bytes + manifest.segments.stored_size +
            (manifest.weight_metadata ? manifest.weight_metadata->stored_size
                                      : 0) +
            (manifest.object_storage ? manifest.object_storage->stored_size
                                     : 0) +
            (manifest.vsegment_partitions
                 ? manifest.vsegment_partitions->stored_size
                 : 0) +
            manifest_json.size() + descriptor_json.size();
    });
    return metric_timer.Success(descriptor_json);
}

}  // namespace mooncake
