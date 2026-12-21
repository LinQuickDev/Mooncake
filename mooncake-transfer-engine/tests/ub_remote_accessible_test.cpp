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

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common.h"
#include "config.h"
#include "error.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "transport/kunpeng_transport/ub_context.h"
#include "transport/kunpeng_transport/ub_transport.h"
#include "mock_urma.h"
#include "transport/kunpeng_transport/urma/urma_endpoint.h"

namespace mooncake {

class UbTransportTestPeer {
   public:
    static void bindMetadata(UbTransport& transport,
                             std::shared_ptr<TransferMetadata> metadata,
                             std::string local_server_name) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = std::move(local_server_name);
    }

    static void bindTopology(UbTransport& transport,
                             std::shared_ptr<Topology> topology) {
        transport.local_topology_ = std::move(topology);
    }

    static void addContext(UbTransport& transport,
                           std::shared_ptr<UbContext> context) {
        transport.context_list_.push_back(std::move(context));
    }

    static int allocateLocalSegmentID(UbTransport& transport) {
        return transport.allocateLocalSegmentID();
    }
};

}  // namespace mooncake

using namespace mooncake;

namespace {

constexpr char kLocalServerName[] = "ub-remote-access-test:1234";

class ScopedUbConfig {
   public:
    ScopedUbConfig(uint64_t max_seg_size, size_t slice_size,
                   size_t fragment_limit)
        : saved_(globalConfig()) {
        globalConfig().max_seg_size = max_seg_size;
        globalConfig().slice_size = slice_size;
        globalConfig().fragment_limit = fragment_limit;
    }

    ~ScopedUbConfig() { globalConfig() = saved_; }

   private:
    GlobalConfig saved_;
};

class FakeMetadataStoragePlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string& key, Json::Value& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }

    bool set(const std::string& key, const Json::Value& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_[key] = value;
        return true;
    }

    bool remove(const std::string& key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_.erase(key);
        return true;
    }

   private:
    std::mutex mutex_;
    std::map<std::string, Json::Value> store_;
};

class TestableTransferMetadata : public TransferMetadata {
   public:
    explicit TestableTransferMetadata(
        std::shared_ptr<MetadataStoragePlugin> storage_plugin)
        : TransferMetadata(std::move(storage_plugin)) {}
};

class UbRemoteAccessibleTest : public ::testing::Test {
   protected:
    static constexpr uint64_t kMaxSegSize = 4096;

    void SetUp() override {
        config_guard_ =
            std::make_unique<ScopedUbConfig>(kMaxSegSize, 1024, 256);
        ASSERT_TRUE(UrmaContext::init());
        urma_inited_ = true;
        plugin_ = std::make_shared<FakeMetadataStoragePlugin>();
        metadata_ = std::make_shared<TestableTransferMetadata>(plugin_);
        topology_ = std::make_shared<Topology>();
        ASSERT_EQ(topology_->parse(R"({"cpu:0": [["mock_urma_device"], []]})"),
                  0);

        transport_ = std::make_unique<UbTransport>();
        UbTransportTestPeer::bindTopology(*transport_, topology_);
        UbTransportTestPeer::bindMetadata(*transport_, metadata_,
                                          kLocalServerName);
        auto context =
            std::make_shared<UrmaContext>(*transport_, "mock_urma_device", 4);
        ASSERT_EQ(context->doConstruct(globalConfig()), 0);
        UbTransportTestPeer::addContext(*transport_, std::move(context));
        ASSERT_EQ(UbTransportTestPeer::allocateLocalSegmentID(*transport_), 0);
        mock_urma::clearRegistrations();
    }

    void TearDown() override {
        transport_.reset();
        metadata_.reset();
        topology_.reset();
        plugin_.reset();
        if (urma_inited_) {
            UrmaContext::uninit();
            urma_inited_ = false;
        }
    }

    std::unique_ptr<ScopedUbConfig> config_guard_;
    std::shared_ptr<FakeMetadataStoragePlugin> plugin_;
    std::shared_ptr<TransferMetadata> metadata_;
    std::shared_ptr<Topology> topology_;
    std::unique_ptr<UbTransport> transport_;
    bool urma_inited_ = false;
};

TEST_F(UbRemoteAccessibleTest,
       LocalOnlyPublishesEmptyTsegAndRegistersLocalOnlyAccess) {
    std::vector<char> local(4096, 0x11);
    std::vector<char> public_buf(4096, 0x22);
    const uint64_t local_addr = reinterpret_cast<uint64_t>(local.data());
    const uint64_t public_addr = reinterpret_cast<uint64_t>(public_buf.data());

    ASSERT_EQ(transport_->registerLocalMemory(local.data(), local.size(),
                                              "cpu:0", false, true),
              0);
    ASSERT_EQ(transport_->registerLocalMemory(
                  public_buf.data(), public_buf.size(), "cpu:0", true, true),
              0);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 2u);

    const auto& local_desc = desc->buffers[0];
    ASSERT_EQ(local_desc.addr, local_addr);
    ASSERT_EQ(local_desc.tseg.size(), 1u);
    EXPECT_TRUE(local_desc.tseg[0].empty());
    ASSERT_EQ(local_desc.l_seg_index.size(), 1u);

    const auto& public_desc = desc->buffers[1];
    ASSERT_EQ(public_desc.addr, public_addr);
    ASSERT_EQ(public_desc.tseg.size(), 1u);
    EXPECT_FALSE(public_desc.tseg[0].empty());
    ASSERT_EQ(public_desc.l_seg_index.size(), 1u);

    const auto registrations = mock_urma::getRegistrations();
    ASSERT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations[0].va, local_addr);
    EXPECT_EQ(registrations[0].length, local.size());
    EXPECT_EQ(registrations[0].access,
              static_cast<uint32_t>(URMA_ACCESS_LOCAL_ONLY));
    EXPECT_EQ(registrations[1].va, public_addr);
    EXPECT_EQ(registrations[1].length, public_buf.size());
    EXPECT_EQ(registrations[1].access,
              static_cast<uint32_t>(URMA_ACCESS_READ | URMA_ACCESS_WRITE |
                                    URMA_ACCESS_ATOMIC));

    // Local source selection: a local-only buffer has empty tseg entries and
    // is indexed through l_seg_index, so it needs require_remote_seg=false.
    int buffer_id = -1, device_id = -1;
    ASSERT_EQ(UbTransport::selectDevice(desc.get(), local_addr, local.size(),
                                        buffer_id, device_id,
                                        /*retry_cnt=*/0,
                                        /*require_remote_seg=*/false),
              0);
    EXPECT_EQ(buffer_id, 0);
    EXPECT_EQ(device_id, 0);

    // The strict default must still reject a local-only buffer: it publishes
    // no remote segment, so it can never be a remote or loopback target.
    buffer_id = device_id = -1;
    EXPECT_EQ(UbTransport::selectDevice(desc.get(), local_addr, local.size(),
                                        buffer_id, device_id),
              ERR_ADDRESS_NOT_REGISTERED);

    // A peer decodes the serialized local descriptor without l_seg_index.
    auto peer_meta = std::make_shared<TestableTransferMetadata>(plugin_);
    auto decoded = peer_meta->getSegmentDescByName(kLocalServerName);
    ASSERT_NE(decoded, nullptr);
    ASSERT_EQ(decoded->buffers.size(), 2u);

    const auto& decoded_local = decoded->buffers[0];
    ASSERT_EQ(decoded_local.addr, local_addr);
    ASSERT_EQ(decoded_local.tseg.size(), 1u);
    EXPECT_TRUE(decoded_local.tseg[0].empty());
    EXPECT_TRUE(decoded_local.l_seg_index.empty());

    const auto& decoded_public = decoded->buffers[1];
    ASSERT_EQ(decoded_public.addr, public_addr);
    ASSERT_EQ(decoded_public.tseg.size(), 1u);
    EXPECT_FALSE(decoded_public.tseg[0].empty());

    buffer_id = device_id = -1;
    EXPECT_EQ(UbTransport::selectDevice(decoded.get(), local_addr, local.size(),
                                        buffer_id, device_id),
              ERR_ADDRESS_NOT_REGISTERED);
    buffer_id = device_id = -1;
    ASSERT_EQ(
        UbTransport::selectDevice(decoded.get(), public_addr, public_buf.size(),
                                  buffer_id, device_id),
        0);
    EXPECT_EQ(buffer_id, 1);
    EXPECT_EQ(device_id, 0);

    EXPECT_EQ(transport_->unregisterLocalMemory(local.data(), true), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(public_buf.data(), true), 0);
}

TEST_F(UbRemoteAccessibleTest, LocalLoopbackRejectsLocalOnlyTarget) {
    std::vector<char> source(4096, 0x55);
    std::vector<char> target(4096, 0x66);
    const uint64_t source_addr = reinterpret_cast<uint64_t>(source.data());
    const uint64_t target_addr = reinterpret_cast<uint64_t>(target.data());

    ASSERT_EQ(transport_->registerLocalMemory(source.data(), source.size(),
                                              "cpu:0", true, true),
              0);
    ASSERT_EQ(transport_->registerLocalMemory(target.data(), target.size(),
                                              "cpu:0", false, true),
              0);

    auto local_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);

    int buffer_id = -1, device_id = -1;
    EXPECT_EQ(UbTransport::selectDevice(local_desc.get(), target_addr, 512,
                                        buffer_id, device_id),
              ERR_ADDRESS_NOT_REGISTERED);
    buffer_id = device_id = -1;
    EXPECT_EQ(UbTransport::selectDevice(local_desc.get(), target_addr, 512,
                                        buffer_id, device_id,
                                        /*retry_cnt=*/0,
                                        /*require_remote_seg=*/false),
              0);
    EXPECT_EQ(buffer_id, 1);
    EXPECT_EQ(device_id, 0);
    buffer_id = device_id = -1;
    EXPECT_EQ(UbTransport::selectDevice(local_desc.get(), source_addr, 512,
                                        buffer_id, device_id,
                                        /*retry_cnt=*/0,
                                        /*require_remote_seg=*/false),
              0);
    EXPECT_EQ(buffer_id, 0);
    EXPECT_EQ(device_id, 0);

    mock_urma::resetCounters();
    auto batch_id = transport_->allocateBatchID(1);
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = source.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = target_addr;
    req.length = 512;
    ASSERT_TRUE(transport_->submitTransfer(batch_id, {req}).ok());

    Transport::TransferStatus status{};
    ASSERT_EQ(transport_->getTransferStatus(batch_id, 0, status), Status::OK());
    EXPECT_EQ(status.s, Transport::TransferStatusEnum::FAILED);
    EXPECT_EQ(status.transferred_bytes, 0u);
    const auto counters = mock_urma::getCounters();
    EXPECT_EQ(counters.import_calls, 0u);
    EXPECT_EQ(counters.post_send_calls, 0u);

    ASSERT_EQ(transport_->freeBatchID(batch_id), Status::OK());
    EXPECT_EQ(transport_->unregisterLocalMemory(source.data(), true), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(target.data(), true), 0);
}

TEST_F(UbRemoteAccessibleTest, ChunkedRegistrationAppliesAccessToEveryChunk) {
    const size_t local_length = kMaxSegSize * 2 + 128;
    std::vector<char> local(local_length, 0x33);
    ASSERT_EQ(transport_->registerLocalMemory(local.data(), local.size(),
                                              "cpu:0", false, true),
              0);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 3u);
    for (const auto& buffer : desc->buffers) {
        ASSERT_EQ(buffer.tseg.size(), 1u);
        EXPECT_TRUE(buffer.tseg[0].empty());
        ASSERT_EQ(buffer.l_seg_index.size(), 1u);
    }

    const auto local_registrations = mock_urma::getRegistrations();
    const std::vector<uint64_t> expected_lengths = {kMaxSegSize, kMaxSegSize,
                                                    128};
    ASSERT_EQ(local_registrations.size(), expected_lengths.size());
    for (size_t i = 0; i < expected_lengths.size(); ++i) {
        EXPECT_EQ(local_registrations[i].va,
                  reinterpret_cast<uint64_t>(local.data()) + i * kMaxSegSize);
        EXPECT_EQ(local_registrations[i].length, expected_lengths[i]);
        EXPECT_EQ(local_registrations[i].access,
                  static_cast<uint32_t>(URMA_ACCESS_LOCAL_ONLY));
    }

    mock_urma::clearRegistrations();
    const size_t public_length = kMaxSegSize + 64;
    std::vector<char> public_buf(public_length, 0x44);
    ASSERT_EQ(transport_->registerLocalMemory(
                  public_buf.data(), public_buf.size(), "cpu:0", true, true),
              0);

    const auto public_registrations = mock_urma::getRegistrations();
    ASSERT_EQ(public_registrations.size(), 2u);
    for (const auto& registration : public_registrations) {
        EXPECT_EQ(registration.access,
                  static_cast<uint32_t>(URMA_ACCESS_READ | URMA_ACCESS_WRITE |
                                        URMA_ACCESS_ATOMIC));
    }

    EXPECT_EQ(transport_->unregisterLocalMemory(local.data(), true), 0);
    EXPECT_EQ(transport_->unregisterLocalMemory(public_buf.data(), true), 0);
}

}  // namespace
