/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 * MemCache_Hybrid is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

// Benchmark: meta_service metadata processing performance under multi-process
// concurrent Put/Get pressure.
//
// Put = Alloc + Update (simulating MmcClientDefault::Put, BM data copy stubbed)
// Get = GetRequest (BM data copy stubbed)
// Both support single and batch variants. Batch size is randomly picked from
// a configurable [min, max] range per operation.
//
// MMC library logs are redirected to a file; only benchmark messages appear
// on screen.
//
// Usage:
//   bench_meta_service [options]
// Options:
//   -p <processes>    Client process count                    (default: 4)
//   -t <threads>      Threads per process                     (default: 4)
//   -n <ops>          Operations per thread                    (default: 5000)
//   -k <keyspace>     Key space size                          (default: 20000)
//   -w <warmup>       Warmup key count (Put pre-fill)         (default: 5000)
//   -s <blobsize>     Blob size in bytes                      (default: 32768)
//   -r <putPercent>   Put percentage (1-99)                    (default: 50)
//   -b <min,max>      Batch size range (comma-separated)      (default: 1,32)
//   -c <capacityMB>   Mock HBM capacity per rank in MB        (default: 16384)
//   -l <logFile>      Log file for MMC library output          (default: bench_meta_service.log)
//   --perf             Enable perf profiling of meta_service     (default: off)
//   --perf-freq <hz>   perf record sample frequency                (default: 99)

#include <algorithm>
#include <array>
#include <atomic>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdarg>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <random>
#include <sstream>
#include <string>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "mmc_blob_allocator.h"
#include "mmc_blob_state.h"
#include "mmc_def.h"
#include "mmc_logger.h"
#include "mmc_meta_metric_manager.h"
#include "mmc_meta_net_client.h"
#include "mmc_meta_service.h"
#include "mmc_msg_client_meta.h"
#include "mmc_net_common.h"
#include "mmc_ptracer.h"
#include "mmc_ref.h"
#include "mmc_types.h"
#include "prefix_workload.h"

using namespace std;
using namespace ock::mmc;

namespace {
constexpr int kDefaultProcessCount = 4;
constexpr int kDefaultThreadCount = 4;
constexpr int kDefaultOpsPerThread = 5000;
constexpr int kDefaultKeySpaceSize = 20000;
constexpr int kDefaultWarmupKeyCount = 5000;
constexpr uint64_t kDefaultBlobSize = SIZE_32K;
constexpr int kDefaultPutPercent = 50;
constexpr int kDefaultMinBatch = 1;
constexpr int kDefaultMaxBatch = 32;
constexpr uint64_t kDefaultCapacityMB = 16384;
constexpr const char *kDefaultLogFile = "bench_meta_service.log";

constexpr int kMetaServicePort = 16078;
constexpr int kConfigStorePort = 16081;
constexpr int kMetricsPort = 16080;
constexpr uint64_t kMockHbmGvaBase = 0x200000000ULL;
constexpr uint64_t kMockHbmGvaStride = 0x100000000ULL;
constexpr uint16_t kEvictThresholdHigh = 95;
constexpr uint16_t kEvictThresholdLow = 90;
constexpr int kLogRotationFileSize = 2 * 1024 * 1024;
constexpr int kLogRotationFileCount = 20;
constexpr const char *kPtracerDumpPath = "/var/log/memfabric_hybrid";
constexpr int kPtracerType = 1;
constexpr int kRpcTimeoutMs = 30000;
constexpr int kNetClientThreadCount = 2;
constexpr int kMetaServiceRankId = 0;
constexpr int kMicroSecPerSec = 1000000;
constexpr int kPercentileDivisor = 100;
constexpr int kPercentileP50 = 50;
constexpr int kPercentileP95 = 95;
constexpr int kPercentileP99 = 99;
constexpr int kPercentileP999 = 999;
constexpr int kPercentileP999Divisor = 1000;
constexpr size_t kLatencyHistogramBucketCount = 64;
constexpr int kTableWidth = 100;
constexpr int kMetaServiceReadyWaitSec = 3;
constexpr int kMaxProcessCount = 32;
constexpr int kPerfReadyWaitSec = 1;
constexpr int kPerfStopTimeoutSec = 10;
constexpr int kPerfExecFailCode = 127;
constexpr int kDefaultPerfFreq = 99;
constexpr const char *kDefaultPerfDataFile = "perf.data";
constexpr int kDefaultMetricsIntervalMs = 1000;
constexpr int kMetricsConnectTimeoutMs = 500;
constexpr int kMetricsReceiveBufferSize = 16 * 1024;
constexpr uint32_t kDefaultPrefixRootCount = 4;
constexpr uint32_t kDefaultPrefixDepth = 8;
constexpr uint32_t kDefaultPrefixFanout = 8;
constexpr uint32_t kDefaultSharedPrefixPercent = 80;
constexpr uint32_t kDefaultSharedPrefixPages = 3;
constexpr uint32_t kDefaultPrefixRequestPages = 6;
constexpr uint32_t kDefaultPrefixComponentCount = 2;
constexpr uint64_t kDefaultPrefixSeed = 42;
constexpr size_t kMaxPrefixDepthMetrics = 64U;

constexpr uint64_t kBytesPerMB = 1024 * 1024;

int gTermFd = STDERR_FILENO;

enum OpType : int { kOpPut = 0, kOpGet, kOpPrefixRequest, kOpTypeCount };

enum class WorkloadMode : uint8_t { RANDOM, PREFIX_TREE };
enum class PrefixAllocationMode : uint8_t { LEGACY, PARENT_AWARE };

inline const char *OpTypeName(OpType t)
{
    switch (t) {
        case kOpPut:
            return "Put";
        case kOpGet:
            return "Get";
        case kOpPrefixRequest:
            return "Prefix";
        default:
            return "Unknown";
    }
}

const char *WorkloadModeName(WorkloadMode mode)
{
    return mode == WorkloadMode::PREFIX_TREE ? "prefix_tree" : "random";
}

const char *PrefixAllocationModeName(PrefixAllocationMode mode)
{
    return mode == PrefixAllocationMode::LEGACY ? "legacy" : "parent-aware";
}

struct BenchConfig {
    int processCount = kDefaultProcessCount;
    int threadCount = kDefaultThreadCount;
    int opsPerThread = kDefaultOpsPerThread;
    int keySpaceSize = kDefaultKeySpaceSize;
    int warmupKeyCount = kDefaultWarmupKeyCount;
    uint64_t blobSize = kDefaultBlobSize;
    int putPercent = kDefaultPutPercent;
    int minBatch = kDefaultMinBatch;
    int maxBatch = kDefaultMaxBatch;
    uint64_t capacityMB = kDefaultCapacityMB;
    std::string logFile = kDefaultLogFile;
    bool perfEnable = false;
    int perfFreq = kDefaultPerfFreq;
    int metricsIntervalMs = kDefaultMetricsIntervalMs;
    WorkloadMode workloadMode = WorkloadMode::RANDOM;
    uint32_t prefixRootCount = kDefaultPrefixRootCount;
    uint32_t prefixDepth = kDefaultPrefixDepth;
    uint32_t prefixFanout = kDefaultPrefixFanout;
    uint32_t sharedPrefixPercent = kDefaultSharedPrefixPercent;
    uint32_t sharedPrefixPages = kDefaultSharedPrefixPages;
    uint32_t prefixRequestPages = kDefaultPrefixRequestPages;
    uint32_t prefixComponentCount = kDefaultPrefixComponentCount;
    uint64_t prefixSeed = kDefaultPrefixSeed;
    bool prefixEvictionEnabled = false;
    bool fifoEvictionEnabled = false;
    bool treeEvictionEnabled = false;
    PrefixAllocationMode prefixAllocationMode = PrefixAllocationMode::PARENT_AWARE;
    bool requireEviction = false;
    bool validatePrefixWorkload = false;
};

bench::PrefixWorkloadConfig ToPrefixWorkloadConfig(const BenchConfig &cfg)
{
    bench::PrefixWorkloadConfig config;
    config.rootCount = cfg.prefixRootCount;
    config.maxDepth = cfg.prefixDepth;
    config.fanout = cfg.prefixFanout;
    config.sharedPrefixPercent = cfg.sharedPrefixPercent;
    config.sharedPrefixPages = cfg.sharedPrefixPages;
    config.requestPages = cfg.prefixRequestPages;
    config.componentCount = cfg.prefixComponentCount;
    config.seed = cfg.prefixSeed;
    return config;
}

void TermLog(const char *fmt, ...)
{
    char buf[1024];
    va_list args;
    va_start(args, fmt);
    int len = vsnprintf(buf, sizeof(buf), fmt, args);
    va_end(args);
    if (len > 0) {
        if (write(gTermFd, buf, static_cast<size_t>(len)) < 0) {
            return;
        }
    }
}

void RedirectLogsToFile(const std::string &logFile)
{
    if (freopen(logFile.c_str(), "a", stdout) == nullptr) {
        TermLog("Failed to redirect stdout to %s\\n", logFile.c_str());
    }
    if (freopen(logFile.c_str(), "a", stderr) == nullptr) {
        TermLog("Failed to redirect stderr to %s\\n", logFile.c_str());
    }
    setbuf(stdout, nullptr);
    setbuf(stderr, nullptr);
}

struct LatencyHistogram {
    std::array<uint64_t, kLatencyHistogramBucketCount> buckets{};
    uint64_t count{0};
    double totalUs{0.0};
    double minUs{0.0};
    double maxUs{0.0};

    void Record(double us)
    {
        const uint64_t value = static_cast<uint64_t>(std::max(0.0, us));
        size_t bucket = 0;
        uint64_t upper = 1;
        while (bucket + 1 < buckets.size() && value > upper) {
            upper <<= 1;
            ++bucket;
        }
        ++buckets[bucket];
        ++count;
        totalUs += us;
        minUs = count == 1 ? us : std::min(minUs, us);
        maxUs = std::max(maxUs, us);
    }

    void MergeFrom(const LatencyHistogram &other)
    {
        for (size_t i = 0; i < buckets.size(); ++i) {
            buckets[i] += other.buckets[i];
        }
        if (other.count > 0) {
            minUs = count == 0 ? other.minUs : std::min(minUs, other.minUs);
            maxUs = std::max(maxUs, other.maxUs);
        }
        count += other.count;
        totalUs += other.totalUs;
    }

    double Percentile(int numerator, int denominator) const
    {
        if (count == 0) {
            return 0.0;
        }
        const uint64_t rank =
            (count * static_cast<uint64_t>(numerator) + denominator - 1) / static_cast<uint64_t>(denominator);
        uint64_t cumulative = 0;
        uint64_t upper = 1;
        for (size_t i = 0; i < buckets.size(); ++i) {
            cumulative += buckets[i];
            if (cumulative >= rank) {
                return static_cast<double>(upper);
            }
            upper <<= 1;
        }
        return maxUs;
    }
};

struct LatencySamples {
    std::vector<double> samplesUs;
    void Record(double us)
    {
        samplesUs.push_back(us);
    }
    void MergeFrom(const LatencySamples &o)
    {
        samplesUs.insert(samplesUs.end(), o.samplesUs.begin(), o.samplesUs.end());
    }
    void ComputeStats(double &avg, double &p50, double &p95, double &p99, double &mn, double &mx) const
    {
        if (samplesUs.empty()) {
            avg = p50 = p95 = p99 = mn = mx = 0.0;
            return;
        }
        std::vector<double> s = samplesUs;
        std::sort(s.begin(), s.end());
        double sum = 0.0;
        for (double v : s)
            sum += v;
        avg = sum / static_cast<double>(s.size());
        mn = s.front();
        mx = s.back();
        auto pct = [&](int p) -> double {
            size_t i = static_cast<size_t>(static_cast<int>(s.size()) * p / kPercentileDivisor);
            return s[std::min(i, s.size() - 1)];
        };
        p50 = pct(kPercentileP50);
        p95 = pct(kPercentileP95);
        p99 = pct(kPercentileP99);
    }
};

struct ThreadStats {
    uint64_t successCount[kOpTypeCount] = {0};
    uint64_t failureCount[kOpTypeCount] = {0};
    LatencySamples latency[kOpTypeCount];
    LatencyHistogram histogram[kOpTypeCount];
    struct PrefixStats {
        uint64_t requestCount{0};
        uint64_t fullHitCount{0};
        uint64_t pageHitCount{0};
        uint64_t pageMissCount{0};
        uint64_t pageWriteCount{0};
        uint64_t componentWriteCount{0};
        uint64_t partialPageCount{0};
        uint64_t lookupFailureCount{0};
        uint64_t writeFailureCount{0};
        int32_t lastWriteFailureResult{MMC_OK};
        std::array<uint64_t, kMaxPrefixDepthMetrics> fullHitsByDepth{};
        std::array<uint64_t, kMaxPrefixDepthMetrics> missesByDepth{};
        std::array<uint64_t, kMaxPrefixDepthMetrics> partialPagesByDepth{};
        std::array<uint64_t, kMaxPrefixDepthMetrics + 1U> contiguousPrefixLengthCount{};
    } prefix;
};

struct PerOpResult {
    uint64_t successCount;
    uint64_t failureCount;
    double avgUs;
    double p50Us;
    double p95Us;
    double p99Us;
    double minUs;
    double maxUs;
    LatencyHistogram histogram;
};

struct ProcessResult {
    int rank;
    int pid;
    int valid;
    PerOpResult ops[kOpTypeCount];
    ThreadStats::PrefixStats prefix;
    double durationSec;
    int padding[8];
};

struct MetaServiceMetricsResult {
    int valid;
    uint64_t evictCount;
    uint64_t leaseWaitTimeoutCount;
    uint64_t prefixTreeNodeCount;
    uint64_t prefixTreeOrphanCount;
    uint64_t prefixTreeStaleHeapPopCount;
    uint64_t prefixTreeStaleHeapInvalidationCount;
    uint64_t prefixTreeHeapAccessRefreshCount;
    uint64_t prefixTreeHeapPushCount;
    uint64_t prefixTreeHeapPopCount;
    uint64_t prefixTreeTouchUpdateCount;
    uint64_t prefixTreeCandidateValidationCount;
    uint64_t prefixTreeLeafCandidateCount;
    uint64_t prefixEvictionAttemptCount;
    uint64_t prefixEvictionSuccessCount;
    uint64_t prefixEvictionLruFallbackCount;
    PrefixTreeIndexStats prefixTreeDiagnostics;
    CapacityEvictionStats capacityEviction;
};

inline double NowUs();

struct MetricsSample {
    double timestampSec;
    std::map<std::string, double> values;
};

class MetricsSampler {
public:
    explicit MetricsSampler(int intervalMs) : intervalMs_(intervalMs) {}

    void Start()
    {
        if (intervalMs_ <= 0) {
            return;
        }
        running_.store(true, std::memory_order_relaxed);
        worker_ = std::thread([this]() { Run(); });
    }

    void Stop()
    {
        SampleOnce();
        running_.store(false, std::memory_order_relaxed);
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    void PrintReport() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (samples_.size() < 2) {
            std::cout << "Metrics samples: " << samples_.size() << " (need at least 2 for delta report)\n";
            return;
        }
        const auto &first = samples_.front();
        const auto &last = samples_.back();
        const auto Delta = [&first, &last](const char *name) {
            const auto firstIter = first.values.find(name);
            const auto lastIter = last.values.find(name);
            if (firstIter == first.values.end() || lastIter == last.values.end()) {
                return 0.0;
            }
            return lastIter->second - firstIter->second;
        };
        double evictRunningPeak = 0.0;
        for (const auto &sample : samples_) {
            auto iter = sample.values.find("memcache_evict_running");
            if (iter != sample.values.end()) {
                evictRunningPeak = std::max(evictRunningPeak, iter->second);
            }
        }
        const auto ValueOrZero = [](const MetricsSample &sample, const char *name) {
            const auto iter = sample.values.find(name);
            return iter == sample.values.end() ? 0.0 : iter->second;
        };
        std::cout << "\n========== MetaService Metrics (sampled every " << intervalMs_ << " ms) ==========\n"
                  << "Samples: " << samples_.size() << ", duration: " << std::fixed << std::setprecision(2)
                  << (last.timestampSec - first.timestampSec) << " sec\n"
                  << "Eviction: attempts=" << Delta("memcache_evict_operations_total")
                  << ", failures=" << Delta("memcache_evict_failures_total")
                  << ", released_bytes=" << Delta("memcache_evict_bytes_total") << ", running_peak=" << evictRunningPeak
                  << "\n"
                  << "Requests: alloc=" << Delta("memcache_alloc_requests_total")
                  << ", get=" << Delta("memcache_get_requests_total")
                  << ", batch_alloc=" << Delta("memcache_batch_alloc_requests_total")
                  << ", batch_get=" << Delta("memcache_batch_get_requests_total") << "\n"
                  << "Stored keys: first=" << ValueOrZero(first, "memcache_stored_keys")
                  << ", last=" << ValueOrZero(last, "memcache_stored_keys") << "\n"
                  << "Prefix tree: nodes=" << ValueOrZero(last, "memcache_prefix_tree_nodes")
                  << ", orphans=" << ValueOrZero(last, "memcache_prefix_tree_orphans")
                  << ", parent_conflicts=" << ValueOrZero(last, "memcache_prefix_tree_parent_conflicts")
                  << ", stale_heap_pops=" << ValueOrZero(last, "memcache_prefix_tree_stale_heap_pops") << "\n"
                  << "Prefix eviction: attempts=" << Delta("memcache_prefix_eviction_attempts_total")
                  << ", successes=" << Delta("memcache_prefix_eviction_success_total")
                  << ", lru_fallbacks=" << Delta("memcache_prefix_eviction_lru_fallback_total") << "\n";
    }

private:
    static bool Fetch(std::map<std::string, double> &values)
    {
        constexpr const char *kRequest = "GET /metrics HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            return false;
        }
        timeval timeout{};
        timeout.tv_sec = kMetricsConnectTimeoutMs / 1000;
        timeout.tv_usec = (kMetricsConnectTimeoutMs % 1000) * 1000;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(kMetricsPort);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0 ||
            send(fd, kRequest, std::strlen(kRequest), 0) < 0) {
            close(fd);
            return false;
        }
        std::string response;
        std::vector<char> buffer(kMetricsReceiveBufferSize);
        ssize_t bytes = 0;
        while ((bytes = recv(fd, buffer.data(), buffer.size(), 0)) > 0) {
            response.append(buffer.data(), static_cast<size_t>(bytes));
        }
        close(fd);
        const size_t bodyPos = response.find("\r\n\r\n");
        if (bodyPos == std::string::npos) {
            return false;
        }
        std::istringstream stream(response.substr(bodyPos + 4));
        std::string line;
        while (std::getline(stream, line)) {
            if (line.empty() || line[0] == '#') {
                continue;
            }
            const size_t separator = line.find(' ');
            if (separator == std::string::npos) {
                continue;
            }
            std::string name = line.substr(0, separator);
            const size_t labelPos = name.find('{');
            if (labelPos != std::string::npos) {
                continue;
            }
            const std::string value = line.substr(separator + 1);
            char *end = nullptr;
            const double parsed = std::strtod(value.c_str(), &end);
            if (end != value.c_str()) {
                values[name] = parsed;
            }
        }
        return !values.empty();
    }

    void Run()
    {
        while (running_.load(std::memory_order_relaxed)) {
            SampleOnce();
            std::this_thread::sleep_for(std::chrono::milliseconds(intervalMs_));
        }
    }

    void SampleOnce()
    {
        if (intervalMs_ <= 0) {
            return;
        }
        std::map<std::string, double> values;
        if (Fetch(values)) {
            std::lock_guard<std::mutex> lock(mutex_);
            samples_.push_back({NowUs() / kMicroSecPerSec, std::move(values)});
        }
    }

    int intervalMs_;
    std::atomic<bool> running_{false};
    std::thread worker_;
    mutable std::mutex mutex_;
    std::vector<MetricsSample> samples_;
};

inline std::string MakeKey(int index)
{
    return "bench_key_" + std::to_string(index);
}
inline std::string MakePutKey(uint32_t rank, int tid, uint64_t counter)
{
    return "bench_p" + std::to_string(rank) + "_t" + std::to_string(tid) + "_" + std::to_string(counter);
}
inline double NowUs()
{
    return static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::high_resolution_clock::now().time_since_epoch())
                                   .count());
}
void CopyStr(const std::string &src, char *dst, size_t sz)
{
    size_t n = std::min(src.length(), sz - 1);
    std::memcpy(dst, src.c_str(), n);
    dst[n] = '\0';
}

void PrintSep()
{
    std::cout << "+" << std::string(kTableWidth - 2, '-') << "+\n";
}

void PrintAggReport(const std::vector<ProcessResult> &results, const BenchConfig &cfg)
{
    double maxDuration = 0.0;
    uint64_t totalSuccess = 0;
    uint64_t totalFailure = 0;
    for (const auto &r : results) {
        maxDuration = std::max(maxDuration, r.durationSec);
        for (int i = 0; i < kOpTypeCount; ++i) {
            totalSuccess += r.ops[i].successCount;
            totalFailure += r.ops[i].failureCount;
        }
    }
    uint64_t totalOps = totalSuccess + totalFailure;

    std::cout << "\n========== Benchmark Report ==========\n\n";
    std::cout << "Processes: " << cfg.processCount << ", Threads/proc: " << cfg.threadCount
              << ", Ops/thread: " << cfg.opsPerThread << ", Put%: " << cfg.putPercent << ", Batch: [" << cfg.minBatch
              << "," << cfg.maxBatch << "]"
              << ", Total ops: " << totalOps << "\n\n";

    PrintSep();
    std::cout << "| " << std::left << std::setw(8) << "Op" << " | " << std::right << std::setw(8) << "Success" << " | "
              << std::right << std::setw(8) << "Fail" << " | " << std::right << std::setw(10) << "Avg(us)" << " | "
              << std::right << std::setw(10) << "P50(us)"
              << " | " << std::right << std::setw(10) << "P95(us)" << " | " << std::right << std::setw(10) << "P99(us)"
              << " | " << std::right << std::setw(10) << "Min(us)"
              << " | " << std::right << std::setw(10) << "Max(us)" << " |\n";
    PrintSep();

    for (int i = 0; i < kOpTypeCount; ++i) {
        uint64_t succ = 0, fail = 0;
        LatencyHistogram globalHistogram;
        for (const auto &r : results) {
            const auto &op = r.ops[i];
            if (op.successCount + op.failureCount == 0)
                continue;
            succ += op.successCount;
            fail += op.failureCount;
            globalHistogram.MergeFrom(op.histogram);
        }
        std::cout << "| " << std::left << std::setw(8) << OpTypeName(static_cast<OpType>(i)) << " | " << std::right
                  << std::setw(8) << succ << " | " << std::right << std::setw(8) << fail << " | " << std::fixed
                  << std::setprecision(2) << std::right << std::setw(10)
                  << (globalHistogram.count == 0 ? 0.0 : globalHistogram.totalUs / globalHistogram.count) << " | "
                  << std::right << std::setw(10) << globalHistogram.Percentile(kPercentileP50, kPercentileDivisor)
                  << " | " << std::right << std::setw(10)
                  << globalHistogram.Percentile(kPercentileP95, kPercentileDivisor) << " | " << std::right
                  << std::setw(10) << globalHistogram.Percentile(kPercentileP99, kPercentileDivisor) << " | "
                  << std::right << std::setw(10) << globalHistogram.minUs << " | " << std::right << std::setw(10)
                  << globalHistogram.maxUs << " |\n";
    }
    PrintSep();

    std::cout << "Global P999(us):";
    for (int i = 0; i < kOpTypeCount; ++i) {
        LatencyHistogram histogram;
        for (const auto &result : results) {
            histogram.MergeFrom(result.ops[i].histogram);
        }
        std::cout << " " << OpTypeName(static_cast<OpType>(i)) << "="
                  << histogram.Percentile(kPercentileP999, kPercentileP999Divisor);
    }
    std::cout << "\n";

    double throughput = (maxDuration > 0.0) ? static_cast<double>(totalOps) / maxDuration : 0.0;
    std::cout << "\nTotal ops: " << totalOps << " (success: " << totalSuccess << ", failure: " << totalFailure << ")\n";
    std::cout << "Max duration (wall): " << std::fixed << std::setprecision(2) << maxDuration << " sec\n";
    std::cout << "Throughput:         " << std::fixed << std::setprecision(2) << throughput << " ops/sec\n\n";

    if (cfg.workloadMode == WorkloadMode::PREFIX_TREE) {
        ThreadStats::PrefixStats prefix{};
        for (const auto &result : results) {
            prefix.requestCount += result.prefix.requestCount;
            prefix.fullHitCount += result.prefix.fullHitCount;
            prefix.pageHitCount += result.prefix.pageHitCount;
            prefix.pageMissCount += result.prefix.pageMissCount;
            prefix.pageWriteCount += result.prefix.pageWriteCount;
            prefix.componentWriteCount += result.prefix.componentWriteCount;
            prefix.partialPageCount += result.prefix.partialPageCount;
            prefix.lookupFailureCount += result.prefix.lookupFailureCount;
            prefix.writeFailureCount += result.prefix.writeFailureCount;
            if (result.prefix.lastWriteFailureResult != MMC_OK) {
                prefix.lastWriteFailureResult = result.prefix.lastWriteFailureResult;
            }
            for (size_t depth = 0; depth < kMaxPrefixDepthMetrics; ++depth) {
                prefix.fullHitsByDepth[depth] += result.prefix.fullHitsByDepth[depth];
                prefix.missesByDepth[depth] += result.prefix.missesByDepth[depth];
                prefix.partialPagesByDepth[depth] += result.prefix.partialPagesByDepth[depth];
            }
            for (size_t depth = 0; depth <= kMaxPrefixDepthMetrics; ++depth) {
                prefix.contiguousPrefixLengthCount[depth] += result.prefix.contiguousPrefixLengthCount[depth];
            }
        }
        const uint64_t totalPages = prefix.pageHitCount + prefix.pageMissCount;
        const double pageHitRate = totalPages == 0 ? 0.0
                                                   : static_cast<double>(prefix.pageHitCount) /
                                                         static_cast<double>(totalPages);
        std::cout << "Prefix workload: requests=" << prefix.requestCount << ", full_hits=" << prefix.fullHitCount
                  << ", page_hits=" << prefix.pageHitCount << ", page_misses=" << prefix.pageMissCount
                  << ", page_hit_rate=" << std::fixed << std::setprecision(2) << pageHitRate * kPercentileDivisor
                  << "%\n"
                  << "                 pages_written=" << prefix.pageWriteCount
                  << ", components_written=" << prefix.componentWriteCount
                   << ", partial_pages=" << prefix.partialPageCount
                   << ", lookup_failures=" << prefix.lookupFailureCount
                   << ", write_failures=" << prefix.writeFailureCount
                   << ", last_write_error=" << prefix.lastWriteFailureResult << "\n\n";
        const size_t reportedDepthCount = std::min<size_t>(cfg.prefixRequestPages, kMaxPrefixDepthMetrics);
        std::cout << "Prefix depth telemetry (full_hits/misses/partial):\n";
        for (size_t depth = 0; depth < reportedDepthCount; ++depth) {
            std::cout << "  depth " << depth << ": " << prefix.fullHitsByDepth[depth] << "/"
                      << prefix.missesByDepth[depth] << "/" << prefix.partialPagesByDepth[depth] << "\n";
        }
        std::cout << "Contiguous prefix lengths:";
        for (size_t depth = 0; depth <= reportedDepthCount; ++depth) {
            std::cout << " " << depth << "=" << prefix.contiguousPrefixLengthCount[depth];
        }
        std::cout << "\n\n";
    }

    std::cout << "Per-process summary:\n";
    std::cout << "  " << std::left << std::setw(6) << "Rank" << " | " << std::right << std::setw(8) << "PID" << " | "
              << std::right << std::setw(8) << "Ops" << " | " << std::right << std::setw(8) << "Succ" << " | "
              << std::right << std::setw(8) << "Fail" << " | " << std::right << std::setw(10) << "Duration" << "\n";
    for (const auto &r : results) {
        uint64_t succ = 0, fail = 0;
        for (int i = 0; i < kOpTypeCount; ++i) {
            succ += r.ops[i].successCount;
            fail += r.ops[i].failureCount;
        }
        std::cout << "  " << std::left << std::setw(6) << r.rank << " | " << std::right << std::setw(8) << r.pid
                  << " | " << std::right << std::setw(8) << (succ + fail) << " | " << std::right << std::setw(8) << succ
                  << " | " << std::right << std::setw(8) << fail << " | " << std::fixed << std::setprecision(2)
                  << std::right << std::setw(10) << r.durationSec << "\n";
    }
    std::cout << "\n";
}

void PrintDirectMetaServiceMetrics(const MetaServiceMetricsResult &metrics)
{
    if (metrics.valid == 0) {
        return;
    }
    const auto averageNs = [](uint64_t totalNs, uint64_t sampleCount) {
        return sampleCount == 0U ? 0.0 : static_cast<double>(totalNs) / static_cast<double>(sampleCount);
    };
    const auto &prefixDiagnostics = metrics.prefixTreeDiagnostics;
    std::cout << "\n========== MetaService Metrics (direct final snapshot) ==========\n"
              << "Eviction: operations=" << metrics.evictCount
              << ", lease_wait_timeouts=" << metrics.leaseWaitTimeoutCount << "\n"
              << "Prefix tree: nodes=" << metrics.prefixTreeNodeCount << ", orphans="
              << metrics.prefixTreeOrphanCount << ", stale_heap_pops=" << metrics.prefixTreeStaleHeapPopCount
              << " (invalid=" << metrics.prefixTreeStaleHeapInvalidationCount
              << "), access_refreshes=" << metrics.prefixTreeHeapAccessRefreshCount
              << ", heap_pushes=" << metrics.prefixTreeHeapPushCount
              << ", heap_pops=" << metrics.prefixTreeHeapPopCount
              << ", touches=" << metrics.prefixTreeTouchUpdateCount
              << ", candidate_validations=" << metrics.prefixTreeCandidateValidationCount
              << ", leaf_candidates=" << metrics.prefixTreeLeafCandidateCount << "\n"
              << "Prefix tree occupancy: ready_leaves=" << prefixDiagnostics.readyLeafCount
              << ", queued_leaves=" << prefixDiagnostics.queuedLeafCount
              << ", heap_size=" << prefixDiagnostics.heapSize
              << ", max_heap_size=" << prefixDiagnostics.maxHeapSize << "\n"
              << "Prefix tree sampled timing(ns): interval=" << prefixDiagnostics.timingSampleInterval
              << ", touch_samples=" << prefixDiagnostics.touchTimingSampleCount
              << ", touch_avg="
              << averageNs(prefixDiagnostics.touchTimingDurationNs, prefixDiagnostics.touchTimingSampleCount)
              << ", pop_samples=" << prefixDiagnostics.popTimingSampleCount
              << ", pop_avg="
              << averageNs(prefixDiagnostics.popTimingDurationNs, prefixDiagnostics.popTimingSampleCount)
              << ", requeue_samples=" << prefixDiagnostics.requeueTimingSampleCount
              << ", requeue_avg="
              << averageNs(prefixDiagnostics.requeueTimingDurationNs, prefixDiagnostics.requeueTimingSampleCount)
              << ", validation_samples=" << prefixDiagnostics.validationTimingSampleCount
              << ", validation_avg="
              << averageNs(prefixDiagnostics.validationTimingDurationNs,
                           prefixDiagnostics.validationTimingSampleCount)
              << ", push_samples=" << prefixDiagnostics.pushTimingSampleCount
              << ", push_avg="
              << averageNs(prefixDiagnostics.pushTimingDurationNs, prefixDiagnostics.pushTimingSampleCount) << "\n"
              << "Prefix tree sampled locks(ns): shard_samples=" << prefixDiagnostics.shardLockTimingSampleCount
              << ", shard_wait_avg="
              << averageNs(prefixDiagnostics.shardLockWaitDurationNs, prefixDiagnostics.shardLockTimingSampleCount)
              << ", shard_hold_avg="
              << averageNs(prefixDiagnostics.shardLockHoldDurationNs, prefixDiagnostics.shardLockTimingSampleCount)
              << ", heap_samples=" << prefixDiagnostics.heapLockTimingSampleCount
              << ", heap_wait_avg="
              << averageNs(prefixDiagnostics.heapLockWaitDurationNs, prefixDiagnostics.heapLockTimingSampleCount)
              << ", heap_hold_avg="
              << averageNs(prefixDiagnostics.heapLockHoldDurationNs, prefixDiagnostics.heapLockTimingSampleCount)
              << "\n"
              << "Prefix eviction: attempts=" << metrics.prefixEvictionAttemptCount
              << ", successes=" << metrics.prefixEvictionSuccessCount
              << ", lru_fallbacks=" << metrics.prefixEvictionLruFallbackCount << "\n"
              << "Capacity eviction: attempts=" << metrics.capacityEviction.attemptCount
              << ", precondition_rejected=" << metrics.capacityEviction.preconditionRejectedCount
              << ", lock_acquired=" << metrics.capacityEviction.lockAcquiredCount
              << ", lock_timeouts=" << metrics.capacityEviction.lockTimeoutCount
              << ", no_candidates=" << metrics.capacityEviction.noCandidateCount
              << ", prefix_alloc_success=" << metrics.capacityEviction.prefixAllocationSuccessCount
              << ", lru_fallback_attempts=" << metrics.capacityEviction.lruFallbackAttemptCount
              << ", lru_alloc_success=" << metrics.capacityEviction.lruAllocationSuccessCount
              << ", exhausted_failures=" << metrics.capacityEviction.exhaustedFailureCount
              << ", alloc_retries=" << metrics.capacityEviction.allocationRetryCount
              << ", alloc_retry_successes=" << metrics.capacityEviction.allocationRetrySuccessCount
              << ", prefix_popped=" << metrics.capacityEviction.prefixCandidatePopCount
              << ", prefix_heap_inspections=" << metrics.capacityEviction.prefixHeapInspectionCount
              << ", prefix_invalid=" << metrics.capacityEviction.prefixCandidateInvalidCount
              << ", prefix_requeued=" << metrics.capacityEviction.prefixCandidateRequeueCount
              << ", prefix_release_attempts=" << metrics.capacityEviction.prefixReleaseAttemptCount
              << ", prefix_release_successes=" << metrics.capacityEviction.prefixReleaseSuccessCount
              << ", lru_release_attempts=" << metrics.capacityEviction.lruReleaseAttemptCount
              << ", lru_release_successes=" << metrics.capacityEviction.lruReleaseSuccessCount << "\n"
              << "Force release: missing=" << metrics.capacityEviction.missingKeyCount
              << ", rank_media_mismatch=" << metrics.capacityEviction.rankMediaMismatchCount
              << ", active_write_lease=" << metrics.capacityEviction.activeWriteLeaseCount
              << ", active_read_lease=" << metrics.capacityEviction.activeReadLeaseCount
              << ", blob_release_failure=" << metrics.capacityEviction.blobReleaseFailureCount
              << ", success=" << metrics.capacityEviction.successfulReleaseCount
              << ", other_error=" << metrics.capacityEviction.otherErrorCount << "\n"
              << "Capacity eviction time(us): total=" << metrics.capacityEviction.totalDurationUs
              << ", prefix=" << metrics.capacityEviction.prefixDurationUs
              << ", lru=" << metrics.capacityEviction.lruDurationUs
              << ", heap_pop=" << metrics.capacityEviction.heapPopDurationUs
              << ", validation=" << metrics.capacityEviction.candidateValidationDurationUs
              << ", requeue=" << metrics.capacityEviction.candidateRequeueDurationUs
              << ", force_release=" << metrics.capacityEviction.forceReleaseDurationUs
              << ", evict_lock_wait=" << metrics.capacityEviction.evictLockWaitDurationUs
              << ", evict_lock_hold=" << metrics.capacityEviction.evictLockHoldDurationUs << "\n"
              << "Object lock time(ns): force_release_wait="
              << metrics.capacityEviction.forceReleaseObjectLockWaitDurationNs
              << ", force_release_scope=" << metrics.capacityEviction.forceReleaseObjectLockScopeDurationNs
              << ", callback_wait=" << metrics.capacityEviction.evictionCallbackObjectLockWaitDurationNs
              << ", callback_hold=" << metrics.capacityEviction.evictionCallbackObjectLockHoldDurationNs << "\n"
              << "Eviction coordination: watermark_started="
              << metrics.capacityEviction.watermarkEvictionStartedCount
              << ", watermark_skipped=" << metrics.capacityEviction.watermarkEvictionSkippedCount
              << ", watermark_time_us=" << metrics.capacityEviction.watermarkEvictionDurationUs
              << ", fragmentation_started=" << metrics.capacityEviction.fragmentationEvictionStartedCount
              << ", fragmentation_skipped=" << metrics.capacityEviction.fragmentationEvictionSkippedCount
              << ", fragmentation_time_us=" << metrics.capacityEviction.fragmentationEvictionDurationUs
              << ", defrag_started=" << metrics.capacityEviction.defragEvictionStartedCount
              << ", defrag_skipped=" << metrics.capacityEviction.defragEvictionSkippedCount
              << ", defrag_time_us=" << metrics.capacityEviction.defragEvictionDurationUs << "\n"
              << "Eviction callback: count=" << metrics.capacityEviction.evictionCallbackCount
              << ", time_us=" << metrics.capacityEviction.evictionCallbackDurationUs << "\n";
}

Result RegisterMockBm(MetaNetClient &client, uint32_t rank, uint64_t gva, uint64_t capacity)
{
    BmRegisterRequest req;
    req.rank_ = rank;
    req.mediaType_ = {MEDIA_HBM};
    req.addr_ = {gva};
    req.capacity_ = {capacity};
    req.storageEnabled_ = false;
    Response resp;
    return client.SyncCall(req, resp, kRpcTimeoutMs);
}

void RegisterMockBackupHandler(MetaNetClient &client)
{
    client.RegisterRetryHandler({},
                                [](const std::vector<uint32_t> &ops, const std::vector<std::string> &keys,
                                   const std::vector<MmcMemBlobDesc> &blobs,
                                   std::vector<Result> &keyResults) -> int32_t {
                                    if (ops.size() != keys.size() || keys.size() != blobs.size()) {
                                        keyResults.assign(keys.size(), MMC_ERROR);
                                        return MMC_INVALID_PARAM;
                                    }
                                    // The benchmark has no local storage service. Acknowledge each metadata backup
                                    // so MetaService can exercise async-flush RPC without requiring a real BM.
                                    keyResults.assign(keys.size(), MMC_OK);
                                    return MMC_OK;
                                },
                                {});
}

Result DoPut(MetaNetClient &client, const std::string &key, uint32_t rank, uint64_t blobSize)
{
    uint64_t operateId = GenerateOperateId(rank);
    AllocRequest allocReq;
    allocReq.key_ = key;
    allocReq.options_ = AllocOptions(blobSize, 1, MEDIA_HBM, {rank}, 0);
    allocReq.operateId_ = operateId;
    AllocResponse allocResp;
    if (client.SyncCall(allocReq, allocResp, kRpcTimeoutMs) != MMC_OK)
        return MMC_ERROR;
    if (allocResp.result_ != MMC_OK || allocResp.blobs_.empty())
        return allocResp.result_;
    auto &blob = allocResp.blobs_[0];
    UpdateRequest updateReq(MMC_WRITE_OK, key, blob.rank_, blob.mediaType_, operateId);
    Response updateResp;
    return client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
}

Result DoBatchPut(MetaNetClient &client, const std::vector<std::string> &keys, uint32_t rank, uint64_t blobSize)
{
    uint64_t operateId = GenerateOperateId(rank);
    std::vector<AllocOptions> options;
    options.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        options.push_back(AllocOptions(blobSize, 1, MEDIA_HBM, {rank}, 0));
    }
    BatchAllocRequest allocReq(keys, options, 0, operateId, rank);
    BatchAllocResponse allocResp;
    if (client.SyncCall(allocReq, allocResp, kRpcTimeoutMs) != MMC_OK)
        return MMC_ERROR;
    BatchUpdateRequest updateReq{};
    for (size_t i = 0; i < keys.size(); ++i) {
        if (i >= allocResp.results_.size() || allocResp.results_[i] != MMC_OK)
            continue;
        if (i >= allocResp.blobs_.size())
            continue;
        for (const auto &blob : allocResp.blobs_[i]) {
            updateReq.keys_.push_back(keys[i]);
            updateReq.ranks_.push_back(blob.rank_);
            updateReq.mediaTypes_.push_back(blob.mediaType_);
            updateReq.actionResults_.push_back(MMC_WRITE_OK);
            updateReq.operateIds_.push_back(operateId);
        }
    }
    if (updateReq.keys_.empty())
        return MMC_ERROR;
    BatchUpdateResponse updateResp;
    return client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
}

Result FinishRead(MetaNetClient &client, const std::string &key, const std::vector<MmcMemBlobDesc> &blobs,
                  uint64_t operateId)
{
    if (blobs.empty()) {
        return MMC_OK;
    }
    BatchUpdateRequest updateReq{};
    for (const auto &blob : blobs) {
        updateReq.keys_.push_back(key);
        updateReq.ranks_.push_back(blob.rank_);
        updateReq.mediaTypes_.push_back(blob.mediaType_);
        updateReq.actionResults_.push_back(MMC_READ_FINISH);
        updateReq.operateIds_.push_back(operateId);
    }
    BatchUpdateResponse updateResp;
    return client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
}

Result FinishBatchRead(MetaNetClient &client, const std::vector<std::string> &keys, const BatchAllocResponse &response,
                       uint64_t operateId)
{
    if (response.blobs_.size() != keys.size()) {
        return MMC_ERROR;
    }
    BatchUpdateRequest updateReq{};
    for (size_t index = 0; index < keys.size(); ++index) {
        for (const auto &blob : response.blobs_[index]) {
            updateReq.keys_.push_back(keys[index]);
            updateReq.ranks_.push_back(blob.rank_);
            updateReq.mediaTypes_.push_back(blob.mediaType_);
            updateReq.actionResults_.push_back(MMC_READ_FINISH);
            updateReq.operateIds_.push_back(operateId);
        }
    }
    if (updateReq.keys_.empty()) {
        return MMC_OK;
    }
    BatchUpdateResponse updateResp;
    return client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
}

Result DoGet(MetaNetClient &client, const std::string &key, uint32_t rank)
{
    const uint64_t operateId = GenerateOperateId(rank);
    GetRequest req(key, rank, operateId, true);
    AllocResponse resp;
    const Result getRet = client.SyncCall(req, resp, kRpcTimeoutMs);
    if (getRet != MMC_OK) {
        return getRet;
    }
    return FinishRead(client, key, resp.blobs_, operateId);
}

Result DoBatchGet(MetaNetClient &client, const std::vector<std::string> &keys, uint32_t rank)
{
    const uint64_t operateId = GenerateOperateId(rank);
    BatchGetRequest req(keys, rank, operateId);
    BatchAllocResponse resp;
    const Result getRet = client.SyncCall(req, resp, kRpcTimeoutMs);
    if (getRet != MMC_OK) {
        return getRet;
    }
    return FinishBatchRead(client, keys, resp, operateId);
}

Result DoBatchGetResults(MetaNetClient &client, const std::vector<std::string> &keys, uint32_t rank,
                         std::vector<Result> &results)
{
    const uint64_t operateId = GenerateOperateId(rank);
    BatchGetRequest req(keys, rank, operateId);
    BatchAllocResponse resp;
    const Result ret = client.SyncCall(req, resp, kRpcTimeoutMs);
    if (ret != MMC_OK) {
        return ret;
    }
    if (resp.results_.size() != keys.size()) {
        return MMC_ERROR;
    }
    const Result finishRet = FinishBatchRead(client, keys, resp, operateId);
    if (finishRet != MMC_OK) {
        return finishRet;
    }
    results = std::move(resp.results_);
    return MMC_OK;
}

Result DoBatchPutWithParents(MetaNetClient &client, const std::vector<std::string> &keys,
                             const std::vector<std::string> &parents, uint32_t rank, uint64_t blobSize,
                             size_t *writtenComponentCount = nullptr)
{
    if (writtenComponentCount != nullptr) {
        *writtenComponentCount = 0;
    }
    if (keys.empty() || parents.empty() || keys.size() % parents.size() != 0) {
        return MMC_INVALID_PARAM;
    }

    const uint64_t operateId = GenerateOperateId(rank);
    std::vector<AllocOptions> options;
    options.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        options.emplace_back(blobSize, 1, MEDIA_HBM, std::vector<uint32_t>{rank}, 0);
    }
    BatchAllocWithParentsRequest allocReq(keys, parents, options, 0, operateId, rank);
    BatchAllocResponse allocResp;
    const Result allocRet = client.SyncCall(allocReq, allocResp, kRpcTimeoutMs);
    if (allocRet != MMC_OK || allocResp.results_.size() != keys.size() || allocResp.blobs_.size() != keys.size()) {
        return allocRet == MMC_OK ? MMC_ERROR : allocRet;
    }

    Result allocationFailure = MMC_OK;
    size_t successfulAllocations = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (allocResp.results_[i] == MMC_OK) {
            if (allocResp.blobs_[i].empty()) {
                allocationFailure = MMC_ERROR;
                break;
            }
            continue;
        }
        if (allocResp.results_[i] != MMC_DUPLICATED_OBJECT) {
            allocationFailure = allocResp.results_[i];
            break;
        }
    }

    // Every successful allocation must complete its write lease, including a request that ultimately fails because a
    // later component could not be allocated. This prevents a failed partial request from leaving allocated entries
    // unreadable until lease expiry.
    const BlobActionResult updateAction = allocationFailure == MMC_OK ? MMC_WRITE_OK : MMC_WRITE_FAIL;
    BatchUpdateRequest updateReq{};
    for (size_t i = 0; i < keys.size(); ++i) {
        if (allocResp.results_[i] != MMC_OK) {
            continue;
        }
        for (const auto &blob : allocResp.blobs_[i]) {
            updateReq.keys_.push_back(keys[i]);
            updateReq.ranks_.push_back(blob.rank_);
            updateReq.mediaTypes_.push_back(blob.mediaType_);
            updateReq.actionResults_.push_back(updateAction);
            updateReq.operateIds_.push_back(operateId);
        }
        ++successfulAllocations;
    }
    if (updateReq.keys_.empty()) {
        return allocationFailure;
    }
    BatchUpdateResponse updateResp;
    const Result updateRet = client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
    if (updateRet != MMC_OK) {
        return updateRet;
    }
    if (updateResp.results_.size() != updateReq.keys_.size()) {
        return MMC_ERROR;
    }
    for (const Result result : updateResp.results_) {
        if (result != MMC_OK) {
            return result;
        }
    }
    if (allocationFailure != MMC_OK) {
        return allocationFailure;
    }
    if (writtenComponentCount != nullptr) {
        *writtenComponentCount = successfulAllocations;
    }
    return MMC_OK;
}

Result DoBatchPutLegacy(MetaNetClient &client, const std::vector<std::string> &keys, uint32_t rank, uint64_t blobSize,
                        size_t *writtenComponentCount = nullptr)
{
    if (writtenComponentCount != nullptr) {
        *writtenComponentCount = 0;
    }
    if (keys.empty()) {
        return MMC_INVALID_PARAM;
    }
    const uint64_t operateId = GenerateOperateId(rank);
    std::vector<AllocOptions> options;
    options.reserve(keys.size());
    for (size_t index = 0; index < keys.size(); ++index) {
        options.emplace_back(blobSize, 1, MEDIA_HBM, std::vector<uint32_t>{rank}, 0);
    }
    BatchAllocRequest allocReq(keys, options, 0, operateId, rank);
    BatchAllocResponse allocResp;
    const Result allocRet = client.SyncCall(allocReq, allocResp, kRpcTimeoutMs);
    if (allocRet != MMC_OK || allocResp.results_.size() != keys.size() || allocResp.blobs_.size() != keys.size()) {
        return allocRet == MMC_OK ? MMC_ERROR : allocRet;
    }

    Result allocationFailure = MMC_OK;
    for (size_t index = 0; index < keys.size(); ++index) {
        if (allocResp.results_[index] == MMC_OK) {
            if (allocResp.blobs_[index].empty()) {
                allocationFailure = MMC_ERROR;
                break;
            }
        } else if (allocResp.results_[index] != MMC_DUPLICATED_OBJECT) {
            allocationFailure = allocResp.results_[index];
            break;
        }
    }

    const BlobActionResult updateAction = allocationFailure == MMC_OK ? MMC_WRITE_OK : MMC_WRITE_FAIL;
    BatchUpdateRequest updateReq{};
    size_t successfulAllocations = 0;
    for (size_t index = 0; index < keys.size(); ++index) {
        if (allocResp.results_[index] != MMC_OK) {
            continue;
        }
        for (const auto &blob : allocResp.blobs_[index]) {
            updateReq.keys_.push_back(keys[index]);
            updateReq.ranks_.push_back(blob.rank_);
            updateReq.mediaTypes_.push_back(blob.mediaType_);
            updateReq.actionResults_.push_back(updateAction);
            updateReq.operateIds_.push_back(operateId);
        }
        ++successfulAllocations;
    }
    if (updateReq.keys_.empty()) {
        return allocationFailure;
    }
    BatchUpdateResponse updateResp;
    const Result updateRet = client.SyncCall(updateReq, updateResp, kRpcTimeoutMs);
    if (updateRet != MMC_OK || updateResp.results_.size() != updateReq.keys_.size()) {
        return updateRet == MMC_OK ? MMC_ERROR : updateRet;
    }
    for (const Result result : updateResp.results_) {
        if (result != MMC_OK) {
            return result;
        }
    }
    if (allocationFailure != MMC_OK) {
        return allocationFailure;
    }
    if (writtenComponentCount != nullptr) {
        *writtenComponentCount = successfulAllocations;
    }
    return MMC_OK;
}

struct PrefixRequestOutcome {
    Result ret{MMC_ERROR};
    uint64_t pageHits{0};
    uint64_t pageMisses{0};
    uint64_t pageWrites{0};
    uint64_t componentWrites{0};
    uint64_t partialPages{0};
    size_t contiguousPrefixLength{0};
    std::array<uint64_t, kMaxPrefixDepthMetrics> fullHitsByDepth{};
    std::array<uint64_t, kMaxPrefixDepthMetrics> missesByDepth{};
    std::array<uint64_t, kMaxPrefixDepthMetrics> partialPagesByDepth{};
};

PrefixRequestOutcome DoPrefixRequest(MetaNetClient &client, const bench::PrefixWorkload &workload,
                                      const bench::PrefixRequest &request, uint32_t rank, uint64_t blobSize,
                                      PrefixAllocationMode allocationMode)
{
    PrefixRequestOutcome outcome;
    if (request.pages.empty()) {
        outcome.ret = MMC_INVALID_PARAM;
        return outcome;
    }
    const std::vector<std::string> keys = workload.MakePageMajorPhysicalKeys(request);
    if (keys.empty() || keys.size() % request.pages.size() != 0) {
        outcome.ret = MMC_INVALID_PARAM;
        return outcome;
    }
    std::vector<Result> getResults;
    outcome.ret = DoBatchGetResults(client, keys, rank, getResults);
    if (outcome.ret != MMC_OK) {
        return outcome;
    }

    const size_t componentCount = keys.empty() ? 0 : keys.size() / request.pages.size();
    size_t cachedPageCount = 0;
    bool contiguousPrefix = true;
    for (size_t pageIndex = 0; pageIndex < request.pages.size(); ++pageIndex) {
        size_t readableComponents = 0;
        for (size_t componentIndex = 0; componentIndex < componentCount; ++componentIndex) {
            if (getResults[pageIndex * componentCount + componentIndex] == MMC_OK) {
                ++readableComponents;
            }
        }
        if (readableComponents == componentCount) {
            if (pageIndex < kMaxPrefixDepthMetrics) {
                ++outcome.fullHitsByDepth[pageIndex];
            }
            if (contiguousPrefix) {
                ++cachedPageCount;
                ++outcome.pageHits;
            }
            continue;
        }
        if (pageIndex < kMaxPrefixDepthMetrics) {
            ++outcome.missesByDepth[pageIndex];
            if (readableComponents != 0) {
                ++outcome.partialPagesByDepth[pageIndex];
            }
        }
        if (contiguousPrefix) {
            if (readableComponents != 0) {
                ++outcome.partialPages;
            }
            contiguousPrefix = false;
        }
    }
    outcome.contiguousPrefixLength = cachedPageCount;
    outcome.pageMisses = request.pages.size() - cachedPageCount;
    if (cachedPageCount == request.pages.size()) {
        outcome.ret = MMC_OK;
        return outcome;
    }

    const bench::PhysicalWritePlan writePlan = workload.MakeWritePlan(request, cachedPageCount);
    size_t writtenComponentCount = 0;
    outcome.ret = allocationMode == PrefixAllocationMode::LEGACY
                      ? DoBatchPutLegacy(client, writePlan.keys, rank, blobSize, &writtenComponentCount)
                      : DoBatchPutWithParents(client, writePlan.keys, writePlan.parents, rank, blobSize,
                                              &writtenComponentCount);
    if (outcome.ret == MMC_OK) {
        outcome.pageWrites = request.pages.size() - cachedPageCount;
        outcome.componentWrites = writtenComponentCount;
    }
    return outcome;
}

void AddPrefixOutcome(ThreadStats::PrefixStats &stats, const PrefixRequestOutcome &outcome)
{
    ++stats.requestCount;
    stats.pageHitCount += outcome.pageHits;
    stats.pageMissCount += outcome.pageMisses;
    stats.pageWriteCount += outcome.pageWrites;
    stats.componentWriteCount += outcome.componentWrites;
    stats.partialPageCount += outcome.partialPages;
    const size_t boundedPrefixLength = std::min(outcome.contiguousPrefixLength, kMaxPrefixDepthMetrics);
    ++stats.contiguousPrefixLengthCount[boundedPrefixLength];
    for (size_t depth = 0; depth < kMaxPrefixDepthMetrics; ++depth) {
        stats.fullHitsByDepth[depth] += outcome.fullHitsByDepth[depth];
        stats.missesByDepth[depth] += outcome.missesByDepth[depth];
        stats.partialPagesByDepth[depth] += outcome.partialPagesByDepth[depth];
    }
    if (outcome.ret != MMC_OK) {
        if (outcome.pageHits == 0 && outcome.pageMisses == 0) {
            ++stats.lookupFailureCount;
        } else {
            ++stats.writeFailureCount;
            stats.lastWriteFailureResult = outcome.ret;
        }
    } else if (outcome.pageMisses == 0) {
        ++stats.fullHitCount;
    }
}

void Worker(MetaNetClient &client, const BenchConfig &cfg, ThreadStats &stats, int tid, uint32_t rank,
            const bench::PrefixWorkload *prefixWorkload)
{
    std::mt19937 rng(
        static_cast<unsigned int>(std::hash<std::thread::id>()(std::this_thread::get_id()) ^ static_cast<size_t>(tid)));
    int getKeyMax = std::max(0, cfg.warmupKeyCount - 1);
    std::uniform_int_distribution<int> getDist(0, getKeyMax);
    std::uniform_int_distribution<int> bd(cfg.minBatch, cfg.maxBatch);
    std::uniform_int_distribution<int> rd(1, 100);
    uint64_t putCounter = 0;

    for (int i = 0; i < cfg.opsPerThread; ++i) {
        if (prefixWorkload != nullptr) {
            const uint64_t requestId =
                (static_cast<uint64_t>(rank) * static_cast<uint64_t>(cfg.threadCount) + static_cast<uint64_t>(tid)) *
                    static_cast<uint64_t>(cfg.opsPerThread) +
                static_cast<uint64_t>(i);
            const bench::PrefixRequest request = prefixWorkload->MakeRequest(requestId);
            const double startUs = NowUs();
            const PrefixRequestOutcome outcome = DoPrefixRequest(client, *prefixWorkload, request, rank, cfg.blobSize,
                                                                  cfg.prefixAllocationMode);
            const double endUs = NowUs();
            if (outcome.ret == MMC_OK) {
                ++stats.successCount[kOpPrefixRequest];
            } else {
                ++stats.failureCount[kOpPrefixRequest];
            }
            stats.latency[kOpPrefixRequest].Record(endUs - startUs);
            stats.histogram[kOpPrefixRequest].Record(endUs - startUs);
            AddPrefixOutcome(stats.prefix, outcome);
            continue;
        }

        bool isPut = rd(rng) <= cfg.putPercent;
        int batchSize = bd(rng);
        OpType op = isPut ? kOpPut : kOpGet;

        double s = NowUs();
        Result ret = MMC_ERROR;
        if (batchSize <= 1) {
            if (isPut) {
                std::string key = MakePutKey(rank, tid, putCounter++);
                ret = DoPut(client, key, rank, cfg.blobSize);
            } else {
                std::string key = MakeKey(getDist(rng));
                ret = DoGet(client, key, rank);
            }
        } else {
            std::vector<std::string> keys;
            keys.reserve(static_cast<size_t>(batchSize));
            if (isPut) {
                for (int j = 0; j < batchSize; ++j) {
                    keys.push_back(MakePutKey(rank, tid, putCounter++));
                }
                ret = DoBatchPut(client, keys, rank, cfg.blobSize);
            } else {
                for (int j = 0; j < batchSize; ++j) {
                    keys.push_back(MakeKey(getDist(rng)));
                }
                ret = DoBatchGet(client, keys, rank);
            }
        }
        double e = NowUs();
        if (ret == MMC_OK)
            stats.successCount[op]++;
        else
            stats.failureCount[op]++;
        stats.latency[op].Record(e - s);
        stats.histogram[op].Record(e - s);
    }
}

void WriteResult(ProcessResult &out, const ThreadStats &stats, double durationSec, int rank, int pid)
{
    out.rank = rank;
    out.pid = pid;
    out.durationSec = durationSec;
    for (int i = 0; i < kOpTypeCount; ++i) {
        out.ops[i].successCount = stats.successCount[i];
        out.ops[i].failureCount = stats.failureCount[i];
        stats.latency[i].ComputeStats(out.ops[i].avgUs, out.ops[i].p50Us, out.ops[i].p95Us, out.ops[i].p99Us,
                                      out.ops[i].minUs, out.ops[i].maxUs);
        out.ops[i].histogram = stats.histogram[i];
    }
    out.valid = 1;
}

pid_t StartPerfOnMetaService(int metaPid, const BenchConfig &cfg)
{
    std::string metaPidStr = std::to_string(metaPid);
    std::string freqStr = std::to_string(cfg.perfFreq);
    pid_t pid = fork();
    if (pid != 0) {
        return pid;
    }
    execlp("perf", "perf", "record", "-F", freqStr.c_str(), "-g", "-p", metaPidStr.c_str(), "-o", kDefaultPerfDataFile,
           nullptr);
    TermLog("[perf] failed to launch perf: %s\n", strerror(errno));
    _exit(kPerfExecFailCode);
}

void StopPerf(pid_t perfPid)
{
    if (perfPid <= 0) {
        return;
    }
    kill(perfPid, SIGINT);
    for (int i = 0; i < kPerfStopTimeoutSec; ++i) {
        int status = 0;
        pid_t r = waitpid(perfPid, &status, WNOHANG);
        if (r == perfPid || r == -1) {
            return;
        }
        sleep(1);
    }
    kill(perfPid, SIGKILL);
    int status = 0;
    waitpid(perfPid, &status, 0);
}

int RunMetaService(const std::string &metaUrl, const std::string &bmUrl, const std::string &metricsUrl,
                   const std::string &logFile, const BenchConfig &benchConfig, MetaServiceMetricsResult *metricsResult)
{
    RedirectLogsToFile(logFile);

    mmc_meta_service_config_t cfg{};
    CopyStr(metaUrl, cfg.discoveryURL, sizeof(cfg.discoveryURL));
    CopyStr(bmUrl, cfg.configStoreURL, sizeof(cfg.configStoreURL));
    CopyStr(metricsUrl, cfg.httpURL, sizeof(cfg.httpURL));
    cfg.haEnable = false;
    cfg.lruType = benchConfig.treeEvictionEnabled ? MMC_META_LRU_TYPE_TREE : MMC_META_LRU_TYPE_SHARDED_LRU;
    cfg.lruShardCount = MMC_DEFAULT_META_LRU_SHARD_COUNT;
    cfg.prefixEvictionEnabled = benchConfig.prefixEvictionEnabled;
    cfg.fifoEvictionEnabled = benchConfig.fifoEvictionEnabled;
    cfg.logLevel = WARN_LEVEL;
    cfg.evictThresholdHigh = kEvictThresholdHigh;
    cfg.evictThresholdLow = kEvictThresholdLow;
    // MmcMetaService validates these even when the benchmark does not use SSD
    // async flush. Keep them aligned with the library's default configuration.
    cfg.asyncFlushIntervalMs = 200;
    cfg.asyncFlushBatchLimit = 20;
    cfg.logRotationFileSize = kLogRotationFileSize;
    cfg.logRotationFileCount = kLogRotationFileCount;
    cfg.accTlsConfig.tlsEnable = false;

    ptracer_config_t ptraceConfig{.tracerType = kPtracerType, .dumpFilePath = kPtracerDumpPath};
    const auto ptraceResult = ptracer_init(&ptraceConfig);
    if (ptraceResult != MMC_OK) {
        TermLog("[meta_service] Warning, init ptracer failed, result: %d, msg: %s\n", ptraceResult,
                ptracer_get_last_err_msg());
    }

    auto svc = MmcMakeRef<MmcMetaService>("benchMetaService");
    if (svc->Start(cfg) != MMC_OK) {
        TermLog("[meta_service] Failed to start!\n");
        ptracer_uninit();
        return 1;
    }
    TermLog("[meta_service] Started at %s\n", metaUrl.c_str());

    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGTERM);
    sigaddset(&mask, SIGINT);
    pthread_sigmask(SIG_BLOCK, &mask, nullptr);
    int sig = 0;
    sigwait(&mask, &sig);

    // The parent sends SIGTERM after all benchmark clients exit. Take one final
    // snapshot before Stop() clears the meta manager and its container.
    size_t keyCount = 0;
    const auto &metaMgrProxy = svc->GetMetaMgrProxy();
    if (metaMgrProxy != nullptr && metaMgrProxy->GetMetaManager() != nullptr) {
        Result countRet = metaMgrProxy->GetMetaManager()->GetKeyCount(keyCount);
        if (countRet != MMC_OK) {
            TermLog("[meta_service] Failed to print final shard distribution: %d\n", countRet);
        }
        if (metricsResult != nullptr) {
            const MmcMetaMetricSnapshot metrics = MmcMetaMetricManager::GetInstance().GetSnapshot();
            const PrefixTreeIndexStats prefixStats = metaMgrProxy->GetMetaManager()->GetPrefixTreeIndexStats();
            metricsResult->evictCount = metrics.evictCount;
            metricsResult->leaseWaitTimeoutCount = metrics.leaseWaitTimeoutCount;
            metricsResult->prefixTreeNodeCount = prefixStats.nodeCount;
            metricsResult->prefixTreeOrphanCount = prefixStats.orphanCount;
            metricsResult->prefixTreeStaleHeapPopCount = prefixStats.staleHeapPopCount;
            metricsResult->prefixTreeStaleHeapInvalidationCount = prefixStats.staleHeapInvalidationCount;
            metricsResult->prefixTreeHeapAccessRefreshCount = prefixStats.heapAccessRefreshCount;
            metricsResult->prefixTreeHeapPushCount = prefixStats.heapPushCount;
            metricsResult->prefixTreeHeapPopCount = prefixStats.heapPopCount;
            metricsResult->prefixTreeTouchUpdateCount = prefixStats.touchUpdateCount;
            metricsResult->prefixTreeCandidateValidationCount = prefixStats.candidateValidationCount;
            metricsResult->prefixTreeLeafCandidateCount = prefixStats.leafCandidateCount;
            metricsResult->prefixEvictionAttemptCount = metrics.prefixEvictionAttemptCount;
            metricsResult->prefixEvictionSuccessCount = metrics.prefixEvictionSuccessCount;
            metricsResult->prefixEvictionLruFallbackCount = metrics.prefixEvictionLruFallbackCount;
            metricsResult->prefixTreeDiagnostics = prefixStats;
            metricsResult->capacityEviction = metaMgrProxy->GetMetaManager()->GetCapacityEvictionStats();
            metricsResult->valid = 1;
        }
    }
    svc->Stop();
    ptracer_uninit();
    TermLog("[meta_service] Stopped (signal %d)\n", sig);
    return 0;
}

int RunClient(const BenchConfig &cfg, int clientIndex, ProcessResult *resultSlot, const std::string &metaUrl,
              const std::string &logFile)
{
    RedirectLogsToFile(logFile);

    uint32_t rank = static_cast<uint32_t>(clientIndex);
    uint64_t gva = kMockHbmGvaBase + static_cast<uint64_t>(clientIndex) * kMockHbmGvaStride;
    uint64_t capacity = cfg.capacityMB * kBytesPerMB;
    std::string clientName = "BenchClient_" + std::to_string(clientIndex);

    auto client = MetaNetClientFactory::GetInstance(metaUrl, clientName);
    if (client.Get() == nullptr || !client->Status()) {
        NetEngineOptions opts;
        opts.name = clientName;
        opts.threadCount = kNetClientThreadCount;
        opts.rankId = rank;
        opts.startListener = false;
        opts.tlsOption.tlsEnable = false;
        opts.logLevel = WARN_LEVEL;
        if (client->Start(opts) != MMC_OK || client->Connect(metaUrl) != MMC_OK) {
            TermLog("[client %d] Failed to connect!\n", clientIndex);
            return 1;
        }
    }

    RegisterMockBackupHandler(*client.Get());
    Result bmRet = RegisterMockBm(*client.Get(), rank, gva, capacity);
    if (bmRet != MMC_OK) {
        TermLog("[client %d] BM register failed: %d\n", clientIndex, bmRet);
        client->Stop();
        return 1;
    }
    TermLog("[client %d] Connected, rank=%u, capacity=%llu MB\n", clientIndex, rank,
            static_cast<unsigned long long>(cfg.capacityMB));

    if (cfg.workloadMode == WorkloadMode::RANDOM) {
        int warmupPerClient = cfg.warmupKeyCount / cfg.processCount;
        int warmupStart = clientIndex * warmupPerClient;
        for (int i = 0; i < warmupPerClient; ++i) {
            std::string key = MakeKey(warmupStart + i);
            DoPut(*client.Get(), key, rank, cfg.blobSize);
        }
    }

    std::unique_ptr<bench::PrefixWorkload> prefixWorkload;
    if (cfg.workloadMode == WorkloadMode::PREFIX_TREE) {
        prefixWorkload = std::make_unique<bench::PrefixWorkload>(ToPrefixWorkloadConfig(cfg));
        std::string error;
        if (!prefixWorkload->IsValid(error)) {
            TermLog("[client %d] Invalid prefix workload: %s\n", clientIndex, error.c_str());
            client->Stop();
            return 1;
        }
    }

    std::vector<ThreadStats> threadStats(static_cast<size_t>(cfg.threadCount));
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(cfg.threadCount));

    double startUs = NowUs();
    for (int t = 0; t < cfg.threadCount; ++t) {
        workers.emplace_back(Worker, std::ref(*client.Get()), std::ref(cfg),
                             std::ref(threadStats[static_cast<size_t>(t)]), t, rank, prefixWorkload.get());
    }
    for (auto &w : workers)
        w.join();
    double endUs = NowUs();
    double durationSec = (endUs - startUs) / static_cast<double>(kMicroSecPerSec);

    ThreadStats merged;
    for (const auto &ts : threadStats) {
        for (int i = 0; i < kOpTypeCount; ++i) {
            merged.successCount[i] += ts.successCount[i];
            merged.failureCount[i] += ts.failureCount[i];
            merged.latency[i].MergeFrom(ts.latency[i]);
            merged.histogram[i].MergeFrom(ts.histogram[i]);
        }
        merged.prefix.requestCount += ts.prefix.requestCount;
        merged.prefix.fullHitCount += ts.prefix.fullHitCount;
        merged.prefix.pageHitCount += ts.prefix.pageHitCount;
        merged.prefix.pageMissCount += ts.prefix.pageMissCount;
        merged.prefix.pageWriteCount += ts.prefix.pageWriteCount;
        merged.prefix.componentWriteCount += ts.prefix.componentWriteCount;
        merged.prefix.partialPageCount += ts.prefix.partialPageCount;
        merged.prefix.lookupFailureCount += ts.prefix.lookupFailureCount;
        merged.prefix.writeFailureCount += ts.prefix.writeFailureCount;
        if (ts.prefix.lastWriteFailureResult != MMC_OK) {
            merged.prefix.lastWriteFailureResult = ts.prefix.lastWriteFailureResult;
        }
        for (size_t depth = 0; depth < kMaxPrefixDepthMetrics; ++depth) {
            merged.prefix.fullHitsByDepth[depth] += ts.prefix.fullHitsByDepth[depth];
            merged.prefix.missesByDepth[depth] += ts.prefix.missesByDepth[depth];
            merged.prefix.partialPagesByDepth[depth] += ts.prefix.partialPagesByDepth[depth];
        }
        for (size_t depth = 0; depth <= kMaxPrefixDepthMetrics; ++depth) {
            merged.prefix.contiguousPrefixLengthCount[depth] += ts.prefix.contiguousPrefixLengthCount[depth];
        }
    }

    WriteResult(*resultSlot, merged, durationSec, static_cast<int>(rank), getpid());
    resultSlot->prefix = merged.prefix;

    uint64_t totalSucc = 0, totalFail = 0;
    for (int i = 0; i < kOpTypeCount; ++i) {
        totalSucc += merged.successCount[i];
        totalFail += merged.failureCount[i];
    }
    TermLog("[client %d] Done: %llu succ, %llu fail, %.2fs\n", clientIndex, static_cast<unsigned long long>(totalSucc),
            static_cast<unsigned long long>(totalFail), durationSec);

    client->Stop();
    return 0;
}

bool ParseArgs(int argc, char *argv[], BenchConfig &cfg)
{
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "-h" || a == "--help") {
            std::cout
                << "Usage: bench_meta_service [options]\n"
                << "  -p <processes>    Client process count                    (default: " << kDefaultProcessCount
                << ")\n"
                << "  -t <threads>      Threads per process                     (default: " << kDefaultThreadCount
                << ")\n"
                << "  -n <ops>          Operations per thread                    (default: " << kDefaultOpsPerThread
                << ")\n"
                << "  -k <keyspace>     Key space size                          (default: " << kDefaultKeySpaceSize
                << ")\n"
                << "  -w <warmup>       Warmup key count (Put pre-fill)         (default: " << kDefaultWarmupKeyCount
                << ")\n"
                << "  -s <blobsize>     Blob size in bytes                      (default: " << kDefaultBlobSize << ")\n"
                << "  -r <putPercent>   Put percentage (1-99)                    (default: " << kDefaultPutPercent
                << ")\n"
                << "  -b <min,max>      Batch size range (comma-separated)      (default: " << kDefaultMinBatch << ","
                << kDefaultMaxBatch << ")\n"
                << "  -c <capacityMB>   Mock HBM capacity per rank in MB        (default: " << kDefaultCapacityMB
                << ")\n"
                << "  -l <logFile>      Log file for MMC library output          (default: " << kDefaultLogFile << ")\n"
                << "  --perf             Enable perf profiling of meta_service     (default: off)\n"
                << "  --perf-freq <hz>   perf record sample frequency                (default: " << kDefaultPerfFreq
                << ")\n"
                << "  --metrics-interval-ms <ms>  Sample /metrics every ms; 0 disables (default: "
                << kDefaultMetricsIntervalMs << ")\n"
                << "  --workload <random|prefix_tree>       Workload mode (default: random)\n"
                << "  --prefix-roots <count>                Prefix-tree root count (default: "
                << kDefaultPrefixRootCount << ")\n"
                << "  --prefix-depth <count>                Maximum prefix depth (default: "
                << kDefaultPrefixDepth << ")\n"
                << "  --prefix-fanout <count>               Maximum children per page (default: "
                << kDefaultPrefixFanout << ")\n"
                << "  --shared-prefix-percent <0-100>       Requests using hot shared prefix (default: "
                << kDefaultSharedPrefixPercent << ")\n"
                << "  --shared-prefix-pages <count>         Hot shared prefix length (default: "
                << kDefaultSharedPrefixPages << ")\n"
                << "  --request-pages <count>               Logical pages per request (default: "
                << kDefaultPrefixRequestPages << ")\n"
                << "  --components <count>                  Physical components per page (default: "
                << kDefaultPrefixComponentCount << ")\n"
                << "  --seed <value>                        Prefix workload seed (default: "
                << kDefaultPrefixSeed << ")\n"
                 << "  --prefix-eviction                     Prefer prefix leaves before LRU eviction"
                 << " (default: off)\n"
                << "  --fifo-eviction                       Keep insertion order instead of promoting on access"
                << " (default: off)\n"
                << "  --tree-eviction                       Use medium-local tree leaves as the only eviction policy"
                << " (default: off)\n"
                << "  --prefix-allocation <legacy|parent-aware>  Allocation API for prefix workload"
                << " (default: parent-aware)\n"
                << "  --require-eviction                    Fail the benchmark if no eviction was observed\n"
                << "  --validate-prefix-workload             Run prefix generator self-check and exit\n";
            return false;
        }
        if (a == "--perf") {
            cfg.perfEnable = true;
            continue;
        }
        if (a == "--validate-prefix-workload") {
            cfg.validatePrefixWorkload = true;
            continue;
        }
        if (a == "--prefix-eviction") {
            cfg.prefixEvictionEnabled = true;
            continue;
        }
        if (a == "--fifo-eviction") {
            cfg.fifoEvictionEnabled = true;
            continue;
        }
        if (a == "--tree-eviction") {
            cfg.treeEvictionEnabled = true;
            continue;
        }
        if (a == "--require-eviction") {
            cfg.requireEviction = true;
            continue;
        }
        if (i + 1 >= argc) {
            std::cerr << "Missing value for " << a << "\n";
            return false;
        }
        std::string v = argv[++i];
        if (a == "-p")
            cfg.processCount = std::max(1, std::min(kMaxProcessCount, std::atoi(v.c_str())));
        else if (a == "-t")
            cfg.threadCount = std::max(1, std::atoi(v.c_str()));
        else if (a == "-n")
            cfg.opsPerThread = std::max(1, std::atoi(v.c_str()));
        else if (a == "-k")
            cfg.keySpaceSize = std::max(1, std::atoi(v.c_str()));
        else if (a == "-w")
            cfg.warmupKeyCount = std::max(0, std::atoi(v.c_str()));
        else if (a == "-s")
            cfg.blobSize = static_cast<uint64_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "-r")
            cfg.putPercent = std::max(1, std::min(99, std::atoi(v.c_str())));
        else if (a == "-b") {
            size_t comma = v.find(',');
            if (comma != std::string::npos) {
                cfg.minBatch = std::max(1, std::atoi(v.substr(0, comma).c_str()));
                cfg.maxBatch = std::max(cfg.minBatch, std::atoi(v.substr(comma + 1).c_str()));
            } else {
                cfg.minBatch = 1;
                cfg.maxBatch = std::max(1, std::atoi(v.c_str()));
            }
        } else if (a == "-c")
            cfg.capacityMB = static_cast<uint64_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "-l")
            cfg.logFile = v;
        else if (a == "--perf-freq")
            cfg.perfFreq = std::max(1, std::atoi(v.c_str()));
        else if (a == "--metrics-interval-ms")
            cfg.metricsIntervalMs = std::max(0, std::atoi(v.c_str()));
        else if (a == "--workload") {
            if (v == "random") {
                cfg.workloadMode = WorkloadMode::RANDOM;
            } else if (v == "prefix_tree") {
                cfg.workloadMode = WorkloadMode::PREFIX_TREE;
            } else {
                std::cerr << "Invalid workload: " << v << "\n";
                return false;
            }
        } else if (a == "--prefix-roots")
            cfg.prefixRootCount = static_cast<uint32_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "--prefix-depth")
            cfg.prefixDepth = static_cast<uint32_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "--prefix-fanout")
            cfg.prefixFanout = static_cast<uint32_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "--shared-prefix-percent")
            cfg.sharedPrefixPercent = static_cast<uint32_t>(std::max(0, std::min(100, std::atoi(v.c_str()))));
        else if (a == "--shared-prefix-pages")
            cfg.sharedPrefixPages = static_cast<uint32_t>(std::max(0, std::atoi(v.c_str())));
        else if (a == "--request-pages")
            cfg.prefixRequestPages = static_cast<uint32_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "--components")
            cfg.prefixComponentCount = static_cast<uint32_t>(std::max(1, std::atoi(v.c_str())));
        else if (a == "--seed")
            cfg.prefixSeed = static_cast<uint64_t>(std::strtoull(v.c_str(), nullptr, 10));
        else if (a == "--prefix-allocation") {
            if (v == "legacy") {
                cfg.prefixAllocationMode = PrefixAllocationMode::LEGACY;
            } else if (v == "parent-aware") {
                cfg.prefixAllocationMode = PrefixAllocationMode::PARENT_AWARE;
            } else {
                std::cerr << "Invalid prefix allocation mode: " << v << "\n";
                return false;
            }
        }
        else {
            std::cerr << "Unknown: " << a << "\n";
            return false;
        }
    }
    return true;
}
} // namespace

int main(int argc, char *argv[])
{
    BenchConfig cfg;
    if (!ParseArgs(argc, argv, cfg))
        return 1;

    if (cfg.validatePrefixWorkload) {
        std::string error;
        if (!bench::ValidatePrefixWorkload(error)) {
            std::cerr << "Prefix workload self-check failed: " << error << std::endl;
            return 1;
        }
        std::cout << "Prefix workload self-check passed." << std::endl;
        return 0;
    }
    if (cfg.treeEvictionEnabled && (cfg.prefixEvictionEnabled || cfg.fifoEvictionEnabled)) {
        std::cerr << "Tree eviction cannot be combined with --prefix-eviction or --fifo-eviction\n";
        return 1;
    }
    if (cfg.workloadMode == WorkloadMode::PREFIX_TREE) {
        if ((cfg.prefixEvictionEnabled || cfg.treeEvictionEnabled) &&
            cfg.prefixAllocationMode != PrefixAllocationMode::PARENT_AWARE) {
            std::cerr << "Prefix or tree eviction requires --prefix-allocation parent-aware\n";
            return 1;
        }
        bench::PrefixWorkload workload(ToPrefixWorkloadConfig(cfg));
        std::string error;
        if (!workload.IsValid(error)) {
            std::cerr << "Invalid prefix workload: " << error << std::endl;
            return 1;
        }
    }

    gTermFd = dup(STDERR_FILENO);
    if (gTermFd < 0)
        gTermFd = STDERR_FILENO;

    FILE *truncateLog = fopen(cfg.logFile.c_str(), "w");
    if (truncateLog)
        fclose(truncateLog);

    std::cout << "============================================================\n"
              << "  MetaService Multi-Process Benchmark (Put/Get)\n"
              << "============================================================\n"
              << "Configuration:\n"
              << "  Processes:    " << cfg.processCount << "\n"
              << "  Threads/proc: " << cfg.threadCount << "\n"
              << "  Ops/thread:   " << cfg.opsPerThread << "\n"
              << "  Total ops:    " << (cfg.processCount * cfg.threadCount * cfg.opsPerThread) << "\n"
               << "  Key space:    " << cfg.keySpaceSize << "\n"
               << "  Workload:     " << WorkloadModeName(cfg.workloadMode) << "\n"
                 << "  Prefix eviction: " << (cfg.prefixEvictionEnabled ? "on" : "off") << "\n"
               << "  FIFO eviction: " << (cfg.fifoEvictionEnabled ? "on" : "off") << "\n"
               << "  Tree eviction: " << (cfg.treeEvictionEnabled ? "on" : "off") << "\n"
                << "  Prefix allocation: " << PrefixAllocationModeName(cfg.prefixAllocationMode) << "\n"
              << "  Blob size:    " << cfg.blobSize << " bytes\n"
              << "  Warmup keys:  " << cfg.warmupKeyCount << "\n"
              << "  Put percent:  " << cfg.putPercent << "%\n"
              << "  Batch range:  [" << cfg.minBatch << ", " << cfg.maxBatch << "]\n"
              << "  HBM/proc:     " << cfg.capacityMB << " MB\n"
              << "  Log file:      " << cfg.logFile << "\n"
              << "  Perf:          "
              << (cfg.perfEnable ? std::string("record -> ") + kDefaultPerfDataFile : std::string("off")) << "\n"
              << "  Metrics:       "
              << (cfg.metricsIntervalMs > 0 ? std::to_string(cfg.metricsIntervalMs) + " ms" : std::string("off"))
              << "\n"
              << std::endl;

    if (cfg.workloadMode == WorkloadMode::PREFIX_TREE) {
        std::cout << "Prefix config: roots=" << cfg.prefixRootCount << ", depth=" << cfg.prefixDepth
                  << ", fanout=" << cfg.prefixFanout << ", shared=" << cfg.sharedPrefixPercent << "%/"
                  << cfg.sharedPrefixPages << " pages, request_pages=" << cfg.prefixRequestPages
                  << ", components=" << cfg.prefixComponentCount << ", seed=" << cfg.prefixSeed << "\n\n";
    }

    std::string metaUrl = "tcp://127.0.0.1:" + std::to_string(kMetaServicePort);
    std::string bmUrl = "tcp://127.0.0.1:" + std::to_string(kConfigStorePort);
    std::string metricsUrl = "http://127.0.0.1:" + std::to_string(kMetricsPort);

    const size_t processResultsSize = sizeof(ProcessResult) * static_cast<size_t>(cfg.processCount);
    const size_t metricsAlignment = alignof(MetaServiceMetricsResult);
    const size_t metricsOffset =
        (processResultsSize + metricsAlignment - 1U) / metricsAlignment * metricsAlignment;
    const size_t shmSize = metricsOffset + sizeof(MetaServiceMetricsResult);
    auto *sharedResults =
        static_cast<ProcessResult *>(mmap(nullptr, shmSize, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    if (sharedResults == MAP_FAILED) {
        std::cerr << "Failed to create shared memory!" << std::endl;
        return 1;
    }
    std::memset(sharedResults, 0, shmSize);
    auto *metricsResult = reinterpret_cast<MetaServiceMetricsResult *>(
        reinterpret_cast<char *>(sharedResults) + metricsOffset);

    std::cout << "[1/3] Starting meta_service process..." << std::endl;
    pid_t metaPid = fork();
    if (metaPid == 0) {
        return RunMetaService(metaUrl, bmUrl, metricsUrl, cfg.logFile, cfg, metricsResult);
    }
    if (metaPid < 0) {
        std::cerr << "Failed to fork meta_service!" << std::endl;
        munmap(sharedResults, shmSize);
        return 1;
    }
    sleep(kMetaServiceReadyWaitSec);
    std::cout << "meta_service started (pid=" << metaPid << ")" << std::endl;

    MetricsSampler metricsSampler(cfg.metricsIntervalMs);
    metricsSampler.Start();

    pid_t perfPid = -1;
    if (cfg.perfEnable) {
        perfPid = StartPerfOnMetaService(metaPid, cfg);
        if (perfPid > 0) {
            sleep(kPerfReadyWaitSec);
            int perfStatus = 0;
            pid_t r = waitpid(perfPid, &perfStatus, WNOHANG);
            if (r == perfPid || r == -1) {
                TermLog("[perf] perf exited early (perf installed? permissions?), profiling disabled\n");
                perfPid = -1;
            } else {
                TermLog("[perf] profiling meta_service (pid=%d) -> %s\n", metaPid, kDefaultPerfDataFile);
            }
        } else {
            TermLog("[perf] failed to fork perf process, profiling disabled\n");
            perfPid = -1;
        }
    }

    std::cout << "\n[2/3] Forking " << cfg.processCount << " client processes..." << std::endl;
    std::vector<pid_t> clientPids;
    for (int i = 0; i < cfg.processCount; ++i) {
        pid_t pid = fork();
        if (pid == 0) {
            int ret = RunClient(cfg, i, &sharedResults[i], metaUrl, cfg.logFile);
            _exit(ret);
        }
        if (pid < 0) {
            std::cerr << "Failed to fork client " << i << "!" << std::endl;
        } else {
            clientPids.push_back(pid);
        }
    }

    std::cout << "\n[3/3] Waiting for " << clientPids.size() << " clients to finish..." << std::endl;
    for (pid_t pid : clientPids) {
        int status = 0;
        waitpid(pid, &status, 0);
    }

    metricsSampler.Stop();

    if (perfPid > 0) {
        StopPerf(perfPid);
        TermLog("[perf] data saved to %s (view: perf report -i %s)\n", kDefaultPerfDataFile, kDefaultPerfDataFile);
    }

    kill(metaPid, SIGTERM);
    int metaStatus = 0;
    waitpid(metaPid, &metaStatus, 0);

    std::vector<ProcessResult> results;
    for (int i = 0; i < cfg.processCount; ++i) {
        if (sharedResults[i].valid) {
            results.push_back(sharedResults[i]);
        }
    }

    if (!results.empty()) {
        PrintAggReport(results, cfg);
    } else {
        std::cerr << "No valid results collected!" << std::endl;
    }
    if (metricsResult->valid != 0) {
        PrintDirectMetaServiceMetrics(*metricsResult);
    } else {
        metricsSampler.PrintReport();
    }

    const bool evictionRequiredButMissing = cfg.requireEviction &&
                                            (metricsResult->valid == 0 || metricsResult->evictCount == 0U);
    if (evictionRequiredButMissing) {
        std::cerr << "Benchmark expected eviction, but MetaService recorded none.\n";
    }
    munmap(sharedResults, shmSize);
    std::cout << "Benchmark finished." << std::endl;
    return evictionRequiredButMissing ? 1 : 0;
}
