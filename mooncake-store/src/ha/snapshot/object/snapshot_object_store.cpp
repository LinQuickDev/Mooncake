#include "ha/snapshot/object/snapshot_object_store.h"

#include <algorithm>

#include "cvm/inter_master_rpc.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/peer_snapshot_object_store.h"
#ifdef HAVE_AWS_SDK
#include "ha/snapshot/object/backends/s3/s3_snapshot_object_store.h"
#endif

namespace mooncake {

namespace {
constexpr char kPeerObjectMissing[] = "Peer snapshot artifact not found";
constexpr char kPeerStoreReadOnly[] = "Peer snapshot store is read-only";
}  // namespace

PeerSnapshotObjectStore::PeerSnapshotObjectStore(
    cvm::InterMasterRpcClient& rpc, std::string peer, std::string cluster,
    std::string source_id, std::function<bool()> cancelled)
    : rpc_(rpc),
      peer_(std::move(peer)),
      cluster_(std::move(cluster)),
      source_id_(std::move(source_id)),
      cancelled_(std::move(cancelled)) {}

tl::expected<SnapshotObjectSlice, std::string> PeerSnapshotObjectStore::Read(
    const std::string& key, uint64_t offset, uint64_t length) {
    if (cancelled_ && cancelled_()) {
        return tl::make_unexpected(std::string("Peer snapshot read cancelled"));
    }
    auto slice = rpc_.ReadStreamSnapshot(peer_, cluster_, source_id_, key,
                                         offset, length);
    if (!slice) {
        if (slice.error() == ErrorCode::OBJECT_NOT_FOUND) {
            return tl::make_unexpected(std::string(kPeerObjectMissing));
        }
        return tl::make_unexpected(peer_ + ": " + toString(slice.error()));
    }
    if (offset > slice->first ||
        slice->second.size() != std::min(length, slice->first - offset)) {
        return tl::make_unexpected("Invalid snapshot slice from " + peer_);
    }
    return std::move(*slice);
}

tl::expected<SnapshotObjectInspection, std::string>
PeerSnapshotObjectStore::InspectObject(const std::string& key) {
    const auto slice = Read(key, 0, 0);
    if (!slice) return tl::make_unexpected(slice.error());
    return SnapshotObjectInspection{slice->first, std::nullopt};
}

tl::expected<void, std::string> PeerSnapshotObjectStore::DownloadBuffer(
    const std::string& key, std::vector<uint8_t>& data) {
    data.clear();
    auto slice = Read(key, 0, kSnapshotPeerReadBytes);
    if (!slice) return tl::make_unexpected(slice.error());
    const auto size = slice->first;
    data = std::move(slice->second);
    while (data.size() < size) {
        slice = Read(key, data.size(), kSnapshotPeerReadBytes);
        if (!slice || slice->first != size) {
            data.clear();
            return tl::make_unexpected(
                slice ? "Snapshot changed during transfer" : slice.error());
        }
        data.insert(data.end(), slice->second.begin(), slice->second.end());
    }
    return {};
}

tl::expected<void, std::string> PeerSnapshotObjectStore::DownloadString(
    const std::string& key, std::string& data) {
    std::vector<uint8_t> bytes;
    auto result = DownloadBuffer(key, bytes);
    if (result) data.assign(bytes.begin(), bytes.end());
    return result;
}

bool PeerSnapshotObjectStore::IsNotFoundError(const std::string& error) const {
    return error == kPeerObjectMissing;
}

std::string PeerSnapshotObjectStore::GetConnectionInfo() const { return peer_; }

tl::expected<void, std::string> PeerSnapshotObjectStore::UploadBuffer(
    const std::string&, const std::vector<uint8_t>&) {
    return tl::make_unexpected(std::string(kPeerStoreReadOnly));
}

tl::expected<void, std::string> PeerSnapshotObjectStore::UploadString(
    const std::string&, const std::string&) {
    return tl::make_unexpected(std::string(kPeerStoreReadOnly));
}

tl::expected<void, std::string>
PeerSnapshotObjectStore::DeleteObjectsWithPrefix(const std::string&) {
    return tl::make_unexpected(std::string(kPeerStoreReadOnly));
}

tl::expected<void, std::string> PeerSnapshotObjectStore::ListObjectsWithPrefix(
    const std::string&, std::vector<std::string>&) {
    return tl::make_unexpected(std::string(kPeerStoreReadOnly));
}

std::unique_ptr<SnapshotObjectStore> SnapshotObjectStore::Create(
    SnapshotObjectStoreType type) {
    switch (type) {
#ifdef HAVE_AWS_SDK
        case SnapshotObjectStoreType::S3:
            return std::make_unique<S3SnapshotObjectStore>();
#else
        case SnapshotObjectStoreType::S3:
            throw std::runtime_error(
                "S3 snapshot object store requested but AWS SDK is not "
                "available. Please rebuild with HAVE_AWS_SDK or use the "
                "'local' object store.");
#endif
        case SnapshotObjectStoreType::LOCAL_FILE:
            return std::make_unique<LocalFileSnapshotObjectStore>();
        default:
            throw std::invalid_argument("Unknown snapshot object store type");
    }
}

}  // namespace mooncake
