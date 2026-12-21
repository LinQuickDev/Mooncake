// Copyright 2026 KVCache.AI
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

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "config.h"
#include "error.h"
#include "topology.h"
#include "urma_api.h"
#include "transfer_metadata.h"
#include "transport/kunpeng_transport/ub_transport.h"

namespace mooncake {
namespace {

// mock_urma only exposes "mock_urma_device", so any other name fails to
// initialize.
constexpr char kBadDevice[] = "ub_missing";
constexpr char kGoodDevice[] = "mock_urma_device";

// #6053: the failed device is listed first, so the healthy one keeps topology
// index 1 while it is the only entry (slot 0) in context_list_.
TEST(UbDeviceIdentityTest, FailedDeviceKeepsHandshakeAndTransferAligned) {
    auto topology = std::make_shared<Topology>();
    ASSERT_EQ(topology->parse(
                  R"({"cpu:0": [["ub_missing", "mock_urma_device"], []]})"),
              0);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    TransferMetadata::RpcMetaDesc rpc_meta{};
    rpc_meta.ip_or_host_name = "127.0.0.1";
    rpc_meta.rpc_port = 0;
    rpc_meta.sockfd = -1;
    std::string server_name = "127.0.0.1:0";
    ASSERT_EQ(metadata->addRpcMetaEntry(server_name, rpc_meta), 0);

    UbTransport transport;
    ASSERT_EQ(transport.install(server_name, metadata, topology), 0);
    auto local_desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_EQ(local_desc->topology.getHcaList().size(), 2u);
    ASSERT_EQ(local_desc->devices.size(), 1u);

    // Passive handshake: the healthy device resolves, the failed one is
    // rejected with a reason.
    TransferMetadata::HandShakeDesc peer, reply;
    peer.local_nic_path = MakeNicPath(server_name, kGoodDevice);
    peer.peer_nic_path = MakeNicPath(server_name, kGoodDevice);
    peer.jetty_num = {1};
    EXPECT_EQ(transport.onSetupConnections(peer, reply), 0);
    EXPECT_EQ(reply.local_nic_path, MakeNicPath(server_name, kGoodDevice));

    TransferMetadata::HandShakeDesc bad_reply;
    peer.peer_nic_path = MakeNicPath(server_name, kBadDevice);
    EXPECT_EQ(transport.onSetupConnections(peer, bad_reply),
              ERR_INVALID_ARGUMENT);
    EXPECT_FALSE(bad_reply.reply_msg.empty());

    // Local transfer is routed through slot 0.
    std::vector<uint8_t> buf(4096, 0x5A);
    ASSERT_EQ(transport.registerLocalMemory(buf.data(), buf.size(), "cpu:0",
                                            true, true),
              0);
    auto batch_id = transport.allocateBatchID(1);
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = buf.size();
    ASSERT_TRUE(transport.submitTransfer(batch_id, {req}).ok());

    Transport::TransferStatus status{};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(transport.getTransferStatus(batch_id, 0, status).ok());
        if (status.s != Transport::WAITING) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(status.s, Transport::COMPLETED);
    EXPECT_TRUE(transport.freeBatchID(batch_id).ok());
    EXPECT_EQ(transport.unregisterLocalMemory(buf.data(), false), 0);
}

TEST(UbDeviceIdentityTest, SelectDeviceMapsByNameAndSkipsMissingSegments) {
    TransferMetadata::SegmentDesc desc;
    desc.protocol = "ub";
    ASSERT_EQ(desc.topology.parse(R"({"cpu:0": [["ub0", "ub1"], []]})"), 0);
    // Slots are in the opposite order to the topology indexes.
    desc.devices.resize(2);
    desc.devices[0].name = "ub1";
    desc.devices[1].name = "ub0";
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = 0x10000;
    buffer.length = 4096;
    buffer.tseg = {"AABB", "CCDD"};
    desc.buffers.push_back(buffer);

    int buffer_id = -1, device_id = -1;
    auto select = [&](const char* hint, int retry_cnt) {
        buffer_id = device_id = -1;
        return UbTransport::selectDevice(&desc, 0x10000, 1024, hint, buffer_id,
                                         device_id, retry_cnt);
    };

    ASSERT_EQ(select("ub0", 0), 0);
    EXPECT_EQ(device_id, 1);
    ASSERT_EQ(select("ub1", 0), 0);
    EXPECT_EQ(device_id, 0);

    // ub0 has no segment: every attempt lands on ub1, even when hinted.
    desc.buffers[0].tseg = {"AABB", ""};
    for (int retry_cnt = 0; retry_cnt < 4; ++retry_cnt) {
        ASSERT_EQ(select("", retry_cnt), 0);
        EXPECT_EQ(device_id, 0);
        ASSERT_EQ(select("ub0", retry_cnt), 0);
        EXPECT_EQ(device_id, 0);
    }

    desc.buffers[0].tseg = {"", ""};
    EXPECT_EQ(select("", 0), ERR_ADDRESS_NOT_REGISTERED);
}

}  // namespace

// Recorded by mock_urma.cpp and declared here because that file is linked only
// when the real liburma is absent, which is the only case this target builds.
namespace mock_urma {
struct Registration {
    uint64_t va;
    uint64_t length;
    uint32_t access;
};
std::vector<Registration> getRegistrations();
void clearRegistrations();
}  // namespace mock_urma

namespace {

constexpr uint64_t kMaxSegSize = 4096;
constexpr uint32_t kPublicAccess =
    URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;

class ScopedMaxSegSize {
   public:
    explicit ScopedMaxSegSize(uint64_t max_seg_size) : saved_(globalConfig()) {
        globalConfig().max_seg_size = max_seg_size;
    }
    ~ScopedMaxSegSize() { globalConfig() = saved_; }

   private:
    GlobalConfig saved_;
};

// Installs a transport on the single mock device with the P2P handshake
// metadata it needs and returns the server name it was installed under.
void installOnMockDevice(UbTransport& transport,
                         std::shared_ptr<TransferMetadata>& metadata) {
    auto topology = std::make_shared<Topology>();
    EXPECT_EQ(topology->parse(R"({"cpu:0": [["mock_urma_device"], []]})"), 0);
    metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    TransferMetadata::RpcMetaDesc rpc_meta{};
    rpc_meta.ip_or_host_name = "127.0.0.1";
    std::string server_name = "127.0.0.1:0";
    EXPECT_EQ(metadata->addRpcMetaEntry(server_name, rpc_meta), 0);
    EXPECT_EQ(transport.install(server_name, metadata, topology), 0);
    mock_urma::clearRegistrations();
}

// remote_accessible=false registers a local-only buffer: URMA gets
// URMA_ACCESS_LOCAL_ONLY and the published tseg entries stay empty, so peers
// and the local loopback cannot import it.
TEST(UbDeviceIdentityTest, LocalOnlyBufferRegistersLocalOnlyAccess) {
    UbTransport transport;
    std::shared_ptr<TransferMetadata> metadata;
    installOnMockDevice(transport, metadata);
    std::vector<uint8_t> local(kMaxSegSize), public_buf(kMaxSegSize);
    ASSERT_EQ(transport.registerLocalMemory(local.data(), local.size(), "cpu:0",
                                            false, true),
              0);
    ASSERT_EQ(transport.registerLocalMemory(
                  public_buf.data(), public_buf.size(), "cpu:0", true, true),
              0);
    const auto local_desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_EQ(local_desc->buffers.size(), 2u);
    EXPECT_TRUE(local_desc->buffers[0].tseg[0].empty());
    EXPECT_FALSE(local_desc->buffers[1].tseg[0].empty());

    const auto registrations = mock_urma::getRegistrations();
    ASSERT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations[0].va, reinterpret_cast<uint64_t>(local.data()));
    EXPECT_EQ(registrations[0].length, local.size());
    EXPECT_EQ(registrations[0].access,
              static_cast<uint32_t>(URMA_ACCESS_LOCAL_ONLY));
    EXPECT_EQ(registrations[1].va,
              reinterpret_cast<uint64_t>(public_buf.data()));
    EXPECT_EQ(registrations[1].access, kPublicAccess);

    ASSERT_EQ(transport.unregisterLocalMemory(local.data(), false), 0);
    ASSERT_EQ(transport.unregisterLocalMemory(public_buf.data(), false), 0);
}

// Every chunk of a buffer larger than max_seg_size is registered with the
// access mode of the whole buffer.
TEST(UbDeviceIdentityTest, ChunkedRegistrationAppliesAccessToEveryChunk) {
    ScopedMaxSegSize config_guard(kMaxSegSize);
    UbTransport transport;
    std::shared_ptr<TransferMetadata> metadata;
    installOnMockDevice(transport, metadata);
    const size_t local_length = kMaxSegSize * 2 + 128;
    std::vector<uint8_t> local(local_length), public_buf(kMaxSegSize + 64);
    ASSERT_EQ(transport.registerLocalMemory(local.data(), local.size(), "cpu:0",
                                            false, true),
              0);
    ASSERT_EQ(transport.registerLocalMemory(
                  public_buf.data(), public_buf.size(), "cpu:0", true, true),
              0);

    const auto registrations = mock_urma::getRegistrations();
    ASSERT_EQ(registrations.size(), 5u);
    const std::vector<uint64_t> expected_lengths = {kMaxSegSize, kMaxSegSize,
                                                    128, kMaxSegSize, 64};
    for (size_t i = 0; i < expected_lengths.size(); ++i) {
        SCOPED_TRACE(i);
        const bool local_only = i < 3;
        const uint8_t* base = local_only ? local.data() : public_buf.data();
        const size_t offset =
            local_only ? i * kMaxSegSize : (i - 3) * kMaxSegSize;
        EXPECT_EQ(registrations[i].va,
                  reinterpret_cast<uint64_t>(base) + offset);
        EXPECT_EQ(registrations[i].length, expected_lengths[i]);
        EXPECT_EQ(registrations[i].access,
                  local_only ? static_cast<uint32_t>(URMA_ACCESS_LOCAL_ONLY)
                             : kPublicAccess);
    }

    ASSERT_EQ(transport.unregisterLocalMemory(local.data(), false), 0);
    ASSERT_EQ(transport.unregisterLocalMemory(public_buf.data(), false), 0);
}

// A local-only buffer is not a valid target, even for a transfer from this
// process to itself.
TEST(UbDeviceIdentityTest, LocalLoopbackRejectsLocalOnlyTarget) {
    UbTransport transport;
    std::shared_ptr<TransferMetadata> metadata;
    installOnMockDevice(transport, metadata);
    std::vector<uint8_t> source(kMaxSegSize), target(kMaxSegSize);
    ASSERT_EQ(transport.registerLocalMemory(source.data(), source.size(),
                                            "cpu:0", true, true),
              0);
    ASSERT_EQ(transport.registerLocalMemory(target.data(), target.size(),
                                            "cpu:0", false, true),
              0);

    auto batch_id = transport.allocateBatchID(1);
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = source.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(target.data());
    req.length = 512;
    ASSERT_TRUE(transport.submitTransfer(batch_id, {req}).ok());

    Transport::TransferStatus status{};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(transport.getTransferStatus(batch_id, 0, status).ok());
        if (status.s != Transport::WAITING) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(status.s, Transport::FAILED);
    EXPECT_EQ(status.transferred_bytes, 0u);
    EXPECT_TRUE(transport.freeBatchID(batch_id).ok());
    ASSERT_EQ(transport.unregisterLocalMemory(source.data(), false), 0);
    ASSERT_EQ(transport.unregisterLocalMemory(target.data(), false), 0);
}

}  // namespace
}  // namespace mooncake
