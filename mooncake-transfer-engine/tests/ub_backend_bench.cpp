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

// Two-process benchmark of the UB transport backends. MC_UB_BACKEND selects
// URMA (default) or OBMM; everything else is the same code for both, so the
// numbers are comparable. The structure follows ub_ubmem_bench.cpp in #5875.
//
// The target's memory comes from ub_allocate_memory(): DRAM for URMA, the
// exported device for OBMM. The initiator's buffers are DRAM for both.
//
//   target:    ./ub_backend_bench --mode=target --metadata_server=<url>
//                  --local_server_name=<A>:12001 --device_name=<urma device>
//   initiator: ./ub_backend_bench --mode=initiator --metadata_server=<url>
//                  --local_server_name=<B>:12002 --device_name=<urma device>
//                  --target_server=<A>:12001 --csv=result.csv
//
// OBMM needs MC_UB_BACKEND=obmm and MC_UB_OBMM_DEV_PATH on both sides, and
// MC_UB_OBMM_PEER_MAP on the initiator. --pool_mb must match on both sides.
//
// Latency is per submitted batch. cpu_cores is the initiator process's CPU
// time over wall time; with --poll_sleep_us=0 it includes busy polling for
// completions, which URMA does and the synchronous OBMM copy does not.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <numa.h>
#include <signal.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "transfer_engine.h"
#include "transport/transport.h"
#include "ub_allocator.h"

DEFINE_uint32(
    visibility_rounds, 0,
    "Verify writes on the target after notification instead of timing");
DEFINE_string(mode, "initiator", "target or initiator");
DEFINE_string(metadata_server, "P2PHANDSHAKE", "Metadata server");
DEFINE_string(local_server_name, "127.0.0.1:12001", "Local host:port");
DEFINE_string(target_server, "", "[initiator] Segment name of the target");
DEFINE_string(device_name, "", "[urma] Comma separated URMA devices");
DEFINE_uint64(pool_mb, 1024, "Target memory in MiB; same on both sides");
DEFINE_string(ops, "read,write", "Operations to run");
DEFINE_string(sizes, "4096,65536,1048576,8388608", "Request sizes in bytes");
DEFINE_string(threads, "1,8,32", "Submitting thread counts");
DEFINE_string(batches, "1,64", "Requests per submission");
DEFINE_double(seconds, 5.0, "Duration of each case");
DEFINE_double(timeout_seconds, 30.0, "Give up on a batch after this long");
DEFINE_uint64(poll_sleep_us, 0, "Sleep between completion polls; 0 = spin");
DEFINE_string(csv, "", "[initiator] Also write the results to this file");

using namespace mooncake;

namespace {

using Clock = std::chrono::steady_clock;

double secondsBetween(Clock::time_point from, Clock::time_point to) {
    return std::chrono::duration<double>(to - from).count();
}

std::string backendName() {
    const char* backend = getenv("MC_UB_BACKEND");
    return backend && *backend ? backend : "urma";
}

std::vector<std::string> splitList(const std::string& text) {
    std::vector<std::string> items;
    std::stringstream stream(text);
    std::string item;
    while (std::getline(stream, item, ','))
        if (!item.empty()) items.push_back(item);
    return items;
}

// Exits on anything but a list of positive integers.
std::vector<size_t> parseSizes(const char* flag, const std::string& text) {
    std::vector<size_t> values;
    for (const auto& item : splitList(text)) {
        char* end = nullptr;
        const unsigned long long value = strtoull(item.c_str(), &end, 10);
        if (*end != '\0' || value == 0)
            LOG(FATAL) << "--" << flag << ": bad value '" << item << "'";
        values.push_back(value);
    }
    return values;
}

double processCpuSeconds() {
    struct rusage usage;
    getrusage(RUSAGE_SELF, &usage);
    return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec +
           (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
}

// Log-scale histogram, about 3% wide per bucket. Keeps long runs of small
// requests from storing every sample.
class LatencyHistogram {
   public:
    void add(double seconds) {
        const double ns = std::max(1.0, seconds * 1e9);
        const size_t bucket = static_cast<size_t>(std::log2(ns) * kPerOctave);
        ++buckets_[std::min(bucket, buckets_.size() - 1)];
        ++count_;
        total_ += seconds;
    }

    void merge(const LatencyHistogram& other) {
        for (size_t i = 0; i < buckets_.size(); ++i)
            buckets_[i] += other.buckets_[i];
        count_ += other.count_;
        total_ += other.total_;
    }

    uint64_t count() const { return count_; }
    double averageUs() const { return count_ ? total_ * 1e6 / count_ : 0; }

    double percentileUs(double fraction) const {
        const uint64_t rank =
            static_cast<uint64_t>(std::ceil(fraction * count_));
        uint64_t seen = 0;
        for (size_t i = 0; i < buckets_.size(); ++i) {
            seen += buckets_[i];
            if (seen >= rank && seen > 0)
                return std::exp2((i + 0.5) / kPerOctave) / 1e3;
        }
        return 0;
    }

   private:
    static constexpr double kPerOctave = 24;
    std::array<uint64_t, 1024> buckets_{};
    uint64_t count_ = 0;
    double total_ = 0;
};

struct Case {
    TransferRequest::OpCode op;
    size_t size;
    size_t threads;
    size_t batch;
};

struct Initiator {
    TransferEngine* engine;
    Transport::SegmentID segment;
    uint64_t remote_base;
    uint8_t* source;  // written to the target
    uint8_t* sink;    // read from the target
    size_t pool;
};

// Submits one batch covering [offset, offset + batch * size) and waits for it.
bool transferBatch(const Initiator& ctx, TransferRequest::OpCode op,
                   uint8_t* local, size_t offset, size_t size, size_t batch) {
    // The transport keeps pointers to the requests until they complete.
    std::vector<TransferRequest> requests(batch);
    for (size_t i = 0; i < batch; ++i) {
        requests[i].opcode = op;
        requests[i].length = size;
        requests[i].source = local + offset + i * size;
        requests[i].target_id = ctx.segment;
        requests[i].target_offset = ctx.remote_base + offset + i * size;
    }
    const auto start = Clock::now();
    const auto batch_id = ctx.engine->allocateBatchID(batch);
    Status s = ctx.engine->submitTransfer(batch_id, requests);
    if (!s.ok()) {
        LOG(ERROR) << "submitTransfer: " << s.ToString();
        return false;
    }
    for (size_t task = 0; task < batch; ++task) {
        for (;;) {
            TransferStatus status;
            s = ctx.engine->getTransferStatus(batch_id, task, status);
            if (!s.ok()) {
                LOG(ERROR) << "getTransferStatus: " << s.ToString();
                return false;
            }
            if (status.s == TransferStatusEnum::COMPLETED) break;
            if (status.s != TransferStatusEnum::WAITING &&
                status.s != TransferStatusEnum::PENDING) {
                LOG(ERROR) << "request " << task << " failed, status "
                           << static_cast<int>(status.s);
                return false;
            }
            if (secondsBetween(start, Clock::now()) > FLAGS_timeout_seconds) {
                LOG(ERROR) << "request " << task << " timed out";
                return false;
            }
            if (FLAGS_poll_sleep_us) usleep(FLAGS_poll_sleep_us);
        }
    }
    s = ctx.engine->freeBatchID(batch_id);
    if (!s.ok() && !s.IsBatchCleanupDeferred()) {
        LOG(ERROR) << "freeBatchID: " << s.ToString();
        return false;
    }
    return true;
}

// Writes fresh data through the case's own path and reads it back. Also sets
// up connections and mappings, so the timed part does not pay for them.
bool verifyRoundTrip(const Initiator& ctx, const Case& c, size_t offset,
                     uint64_t seed) {
    const size_t length = c.size * c.batch;
    uint64_t state = seed * 0x9E3779B97F4A7C15ull + offset + 1;
    for (size_t i = 0; i < length; i += sizeof(state)) {
        state = state * 6364136223846793005ull + 1442695040888963407ull;
        memcpy(ctx.source + offset + i, &state,
               std::min(sizeof(state), length - i));
    }
    memset(ctx.sink + offset, 0, length);
    if (!transferBatch(ctx, TransferRequest::WRITE, ctx.source, offset, c.size,
                       c.batch) ||
        !transferBatch(ctx, TransferRequest::READ, ctx.sink, offset, c.size,
                       c.batch))
        return false;
    if (memcmp(ctx.source + offset, ctx.sink + offset, length) != 0) {
        LOG(ERROR) << "data mismatch at offset " << offset;
        return false;
    }
    return true;
}

struct Result {
    LatencyHistogram latency;
    double wall = 0;
    double cpu = 0;
};

bool runCase(const Initiator& ctx, const Case& c, uint64_t seed,
             Result& result) {
    // Each thread walks its own part of the pool, one batch at a time.
    const size_t window = c.size * c.batch;
    const size_t windows = ctx.pool / c.threads / window;
    const size_t region = windows * window;

    std::atomic<size_t> ready{0};
    std::atomic<bool> go{false};
    std::atomic<bool> failed{false};
    Clock::time_point start;
    std::vector<LatencyHistogram> latencies(c.threads);
    std::vector<std::thread> workers;
    for (size_t t = 0; t < c.threads; ++t) {
        workers.emplace_back([&, t] {
            const size_t base = t * region;
            if (!verifyRoundTrip(ctx, c, base, seed)) failed = true;
            ++ready;
            while (!go.load(std::memory_order_acquire))
                std::this_thread::sleep_for(std::chrono::microseconds(50));
            uint8_t* local =
                c.op == TransferRequest::WRITE ? ctx.source : ctx.sink;
            LatencyHistogram latency;
            auto now = Clock::now();
            for (size_t i = 0;
                 !failed.load(std::memory_order_relaxed) &&
                 (i == 0 || secondsBetween(start, now) < FLAGS_seconds);
                 ++i) {
                const auto begin = now;
                if (!transferBatch(ctx, c.op, local,
                                   base + (i % windows) * window, c.size,
                                   c.batch)) {
                    failed = true;
                    break;
                }
                now = Clock::now();
                latency.add(secondsBetween(begin, now));
            }
            latencies[t] = latency;
        });
    }
    while (ready.load() < c.threads)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const double cpu_start = processCpuSeconds();
    start = Clock::now();
    go.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    result.wall = secondsBetween(start, Clock::now());
    result.cpu = processCpuSeconds() - cpu_start;
    for (const auto& latency : latencies) result.latency.merge(latency);
    return !failed;
}

std::unique_ptr<TransferEngine> createEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    const auto host_port = parseHostNameWithPort(FLAGS_local_server_name);
    if (engine->init(FLAGS_metadata_server, FLAGS_local_server_name,
                     host_port.first, host_port.second)) {
        LOG(ERROR) << "cannot initialize the transfer engine";
        return nullptr;
    }
    // OBMM builds its own topology from MC_UB_OBMM_DEV_PATH.
    if (backendName() == "urma")
        engine->getLocalTopology()->discover(splitList(FLAGS_device_name));
    if (!engine->installTransport("ub", nullptr)) {
        LOG(ERROR) << "cannot install the ub transport";
        return nullptr;
    }
    return engine;
}

// A notification response only means queued. Wait for an explicit reply
// after validation before reusing the same bytes for the next generation.
void checkVisibility(TransferEngine& engine, uint8_t* data, size_t pool,
                     const Initiator* writer) {
    const auto sizes = parseSizes("sizes", FLAGS_sizes);
    if (sizes.size() != 1 || sizes.front() > pool)
        LOG(FATAL) << "visibility needs one --sizes value within the pool";
    const size_t bytes = sizes.front();
    const std::string self = FLAGS_metadata_server == "P2PHANDSHAKE"
                                 ? engine.getLocalIpAndPort()
                                 : FLAGS_local_server_name;
    std::vector<uint8_t> expected(writer ? 0 : bytes);
    for (uint64_t round = 1; round <= FLAGS_visibility_rounds; ++round) {
        const std::string tag = std::to_string(round) + ":" +
                                std::to_string(bytes) + ":" +
                                std::to_string(FLAGS_visibility_rounds);
        uint8_t* pattern = writer ? data : expected.data();
        for (size_t i = 0; i < bytes; ++i)
            pattern[i] = static_cast<uint8_t>(round + i * 31 + (i >> 8));
        if (writer) {
            if (!transferBatch(*writer, TransferRequest::WRITE, data, 0, bytes,
                               1))
                _exit(1);
            if (engine.sendNotifyByName(FLAGS_target_server,
                                        {self, "check:" + tag}))
                LOG(FATAL) << "cannot notify target at " << tag;
        }
        const auto start = Clock::now();
        std::vector<TransferMetadata::NotifyDesc> messages;
        while (messages.empty()) {
            if (engine.getNotifies(messages) ||
                secondsBetween(start, Clock::now()) > FLAGS_timeout_seconds)
                LOG(FATAL) << "notification failed or timed out at " << tag;
        }
        const auto& msg = messages.front();
        if (messages.size() != 1 ||
            msg.notify_msg != (writer ? "ok:" : "check:") + tag)
            LOG(FATAL) << "unexpected notification at " << tag;
        if (!writer) {
            if (memcmp(data, expected.data(), bytes) != 0)
                LOG(FATAL) << "visibility mismatch at round:size:rounds="
                           << tag;
            if (engine.sendNotifyByName(msg.name, {self, "ok:" + tag}))
                LOG(FATAL) << "cannot acknowledge " << tag;
        }
    }
    fprintf(stderr, "VISIBILITY PASS rounds=%u bytes=%zu\n",
            FLAGS_visibility_rounds, bytes);
}

int runTarget() {
    // Block the signals before the engine starts threads that inherit the mask.
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    auto engine = createEngine();
    if (!engine) return 1;
    const size_t pool = FLAGS_pool_mb << 20;
    void* memory = ub_allocate_memory(4096, pool);
    if (!memory) return 1;
    memset(memory, 0, pool);
    if (engine->registerLocalMemory(memory, pool)) {
        LOG(ERROR) << "cannot register the target memory";
        ub_free_memory(memory);
        return 1;
    }
    printf("TARGET READY backend=%s segment=%s pool_mb=%llu\n",
           backendName().c_str(),
           FLAGS_metadata_server == "P2PHANDSHAKE"
               ? engine->getLocalIpAndPort().c_str()
               : FLAGS_local_server_name.c_str(),
           static_cast<unsigned long long>(FLAGS_pool_mb));
    fflush(stdout);

    if (FLAGS_visibility_rounds)
        checkVisibility(*engine, static_cast<uint8_t*>(memory), pool, nullptr);
    int signal_number = 0;
    sigwait(&signals, &signal_number);
    engine->unregisterLocalMemory(memory);
    engine.reset();
    ub_free_memory(memory);
    return 0;
}

int runInitiator() {
    const auto sizes = parseSizes("sizes", FLAGS_sizes);
    const auto threads = parseSizes("threads", FLAGS_threads);
    const auto batches = parseSizes("batches", FLAGS_batches);
    std::vector<TransferRequest::OpCode> ops;
    for (const auto& op : splitList(FLAGS_ops)) {
        if (op != "read" && op != "write")
            LOG(FATAL) << "--ops: expected read or write, got '" << op << "'";
        ops.push_back(op == "read" ? TransferRequest::READ
                                   : TransferRequest::WRITE);
    }
    if (FLAGS_target_server.empty()) LOG(FATAL) << "--target_server is needed";

    auto engine = createEngine();
    if (!engine) return 1;

    Initiator ctx;
    ctx.engine = engine.get();
    ctx.pool = FLAGS_pool_mb << 20;
    ctx.segment = engine->openSegment(FLAGS_target_server);
    auto desc = engine->getMetadata()->getSegmentDescByID(ctx.segment);
    if (!desc || desc->buffers.empty()) {
        LOG(ERROR) << "target " << FLAGS_target_server
                   << " is unknown or has no registered memory";
        return 1;
    }
    // A large registration may be published as several adjacent chunks.
    ctx.remote_base = desc->buffers[0].addr;
    uint64_t remote_bytes = 0;
    for (const auto& buffer : desc->buffers) {
        ctx.remote_base = std::min<uint64_t>(ctx.remote_base, buffer.addr);
        remote_bytes += buffer.length;
    }
    if (remote_bytes < ctx.pool) {
        LOG(ERROR) << "target has " << remote_bytes
                   << " bytes, --pool_mb needs " << ctx.pool;
        return 1;
    }

    auto* local = static_cast<uint8_t*>(numa_alloc_local(2 * ctx.pool));
    if (!local) {
        LOG(ERROR) << "cannot allocate the local buffers";
        return 1;
    }
    memset(local, 0, 2 * ctx.pool);
    if (engine->registerLocalMemory(local, 2 * ctx.pool)) {
        LOG(ERROR) << "cannot register the local buffers";
        numa_free(local, 2 * ctx.pool);
        return 1;
    }
    ctx.source = local;
    ctx.sink = local + ctx.pool;

    if (FLAGS_visibility_rounds) {
        checkVisibility(*engine, local, ctx.pool, &ctx);
        engine->unregisterLocalMemory(local);
        engine.reset();
        numa_free(local, 2 * ctx.pool);
        return 0;
    }

    FILE* csv = nullptr;
    if (!FLAGS_csv.empty()) {
        csv = fopen(FLAGS_csv.c_str(), "w");
        if (!csv) PLOG(FATAL) << "cannot open " << FLAGS_csv;
    }
    auto print = [csv](const std::string& line) {
        for (FILE* out : {stdout, csv}) {
            if (!out) continue;
            fprintf(out, "%s\n", line.c_str());
            fflush(out);
        }
    };
    print(
        "backend,op,size,threads,batch,batches_done,seconds,MiB_per_s,"
        "requests_per_s,avg_us,p50_us,p99_us,cpu_cores");

    uint64_t seed = 0;
    for (auto op : ops)
        for (size_t size : sizes)
            for (size_t batch : batches)
                for (size_t thread_count : threads) {
                    const char* name =
                        op == TransferRequest::READ ? "read" : "write";
                    const Case c{op, size, thread_count, batch};
                    if (ctx.pool / thread_count / batch < size) {
                        fprintf(stderr,
                                "SKIP %s size=%zu threads=%zu batch=%zu: "
                                "needs a larger --pool_mb\n",
                                name, size, thread_count, batch);
                        continue;
                    }
                    Result r;
                    if (!runCase(ctx, c, ++seed, r)) {
                        fprintf(stderr,
                                "FAIL %s size=%zu threads=%zu batch=%zu\n",
                                name, size, thread_count, batch);
                        if (csv) fclose(csv);
                        // Requests may still be in flight, so the buffers
                        // cannot be released safely.
                        fflush(nullptr);
                        _exit(1);
                    }
                    const double requests =
                        static_cast<double>(r.latency.count()) * batch;
                    char line[512];
                    snprintf(line, sizeof(line),
                             "%s,%s,%zu,%zu,%zu,%llu,%.3f,%.1f,%.0f,%.2f,"
                             "%.2f,%.2f,%.2f",
                             backendName().c_str(), name, size, thread_count,
                             batch,
                             static_cast<unsigned long long>(r.latency.count()),
                             r.wall, requests * size / r.wall / (1 << 20),
                             requests / r.wall, r.latency.averageUs(),
                             r.latency.percentileUs(0.50),
                             r.latency.percentileUs(0.99), r.cpu / r.wall);
                    print(line);
                }
    if (csv) fclose(csv);
    engine->unregisterLocalMemory(local);
    engine.reset();
    numa_free(local, 2 * ctx.pool);
    fprintf(stderr, "ALL CASES DONE\n");
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    if (FLAGS_mode == "target") return runTarget();
    if (FLAGS_mode == "initiator") return runInitiator();
    LOG(ERROR) << "--mode must be target or initiator";
    return 1;
}
