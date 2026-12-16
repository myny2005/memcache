/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 * MemCache_Hybrid is licensed under Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#ifndef MEM_FABRIC_MMC_PREFIX_TREE_INDEX_H
#define MEM_FABRIC_MMC_PREFIX_TREE_INDEX_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "mmc_types.h"

namespace ock {
namespace mmc {

enum class PrefixTreeRegistrationStatus : uint8_t {
    INSERTED = 0,
    EXISTING = 1,
    PARENT_CONFLICT = 2,
};

struct PrefixTreeRegistration {
    uint64_t generation{0};
    PrefixTreeRegistrationStatus status{PrefixTreeRegistrationStatus::EXISTING};
};

struct PrefixTreeNodeSnapshot {
    std::string parentKey;
    uint64_t generation{0};
    uint64_t lastAccessSequence{0};
    size_t childCountHint{0};
    bool ready{false};
};

struct PrefixTreeCandidate {
    std::string key;
    uint64_t generation{0};
    uint64_t accessSequence{0};
};

struct PrefixTreeIndexStats {
    size_t nodeCount{0};
    size_t orphanCount{0};
    size_t readyLeafCount{0};
    size_t queuedLeafCount{0};
    size_t heapSize{0};
    size_t maxHeapSize{0};
    uint64_t parentConflictCount{0};
    uint64_t staleHeapPopCount{0};
    uint64_t staleHeapInvalidationCount{0};
    uint64_t heapAccessRefreshCount{0};
    uint64_t heapPushCount{0};
    uint64_t heapPopCount{0};
    uint64_t touchUpdateCount{0};
    uint64_t candidateValidationCount{0};
    uint64_t leafCandidateCount{0};
    uint64_t timingSampleInterval{0};
    uint64_t touchTimingSampleCount{0};
    uint64_t touchTimingDurationNs{0};
    uint64_t popTimingSampleCount{0};
    uint64_t popTimingDurationNs{0};
    uint64_t requeueTimingSampleCount{0};
    uint64_t requeueTimingDurationNs{0};
    uint64_t validationTimingSampleCount{0};
    uint64_t validationTimingDurationNs{0};
    uint64_t pushTimingSampleCount{0};
    uint64_t pushTimingDurationNs{0};
    uint64_t shardLockTimingSampleCount{0};
    uint64_t shardLockWaitDurationNs{0};
    uint64_t shardLockHoldDurationNs{0};
    uint64_t heapLockTimingSampleCount{0};
    uint64_t heapLockWaitDurationNs{0};
    uint64_t heapLockHoldDurationNs{0};
};

// A best-effort, sharded index for prefix-aware eviction. It does not own data, validate reads, or execute eviction.
// Nodes may temporarily be roots or orphans. childCountHint is a policy hint only and must never be used as a data
// correctness condition.
class PrefixTreeIndex {
public:
    PrefixTreeIndex() = default;
    PrefixTreeIndex(const PrefixTreeIndex &) = delete;
    PrefixTreeIndex &operator=(const PrefixTreeIndex &) = delete;

    // Registers a pending node. Re-registering the same edge is idempotent. A conflicting parent preserves the first
    // parent and is reported through registration.status.
    Result RegisterPending(const std::string &key, const std::string &parentKey, PrefixTreeRegistration &registration);

    // Marks an existing node readable and makes it eligible for leaf selection if it has no known children.
    Result MarkReady(const std::string &key, uint64_t &generation);

    // Updates recency only for a known ready node. Callers must invoke it only after their normal metadata read path
    // has confirmed the object is readable.
    Result Touch(const std::string &key);

    Result GetSnapshot(const std::string &key, PrefixTreeNodeSnapshot &snapshot) const;
    Result RemoveIfGeneration(const std::string &key, uint64_t generation);

    // Returns the globally oldest ready candidate leaf after validating its lazy-heap generation and access sequence.
    // No index lock is held when this method returns, so callers must validate the real metadata before acting on the
    // candidate.
    bool PopLeafCandidate(PrefixTreeCandidate &candidate, size_t maxHeapPops = std::numeric_limits<size_t>::max(),
                          size_t *heapPops = nullptr);

    // Requeues a candidate that was not evicted after an external metadata/lease validation. The entry is restored only
    // if it still represents the same ready leaf.
    void RequeueCandidate(const PrefixTreeCandidate &candidate);

    // Validates that a previously returned candidate still represents the same ready leaf. This is intentionally only
    // an index-level policy check; callers must still validate authoritative metadata and leases.
    bool IsCurrentReadyLeaf(const PrefixTreeCandidate &candidate) const;

    PrefixTreeIndexStats GetStats() const;

private:
    static constexpr size_t kShardCount = 64U;
    static constexpr uint64_t kTimingSampleInterval = 1024U;

    struct PrefixTreeNode {
        PrefixTreeNode(const std::string &parent, uint64_t nodeGeneration, uint64_t accessSequence, size_t childCount)
            : parentKey(parent), generation(nodeGeneration), lastAccessSequence(accessSequence),
              childCountHint(childCount)
        {}

        std::string parentKey;
        uint64_t generation{0};
        // Touch updates lastAccessSequence and heapEntryQueued while holding a shared shard lock.
        std::atomic<uint64_t> lastAccessSequence{0};
        size_t childCountHint{0};
        bool ready{false};
        // At most one heap entry is queued for a leaf. A touch updates the sequence in-place and the entry is
        // refreshed only if it reaches the heap top, avoiding one lazy entry per read.
        std::atomic<bool> heapEntryQueued{false};
    };

    struct HeapEntry {
        std::string key;
        uint64_t generation{0};
        uint64_t accessSequence{0};
    };

    struct HeapEntryLater {
        bool operator()(const HeapEntry &left, const HeapEntry &right) const
        {
            return left.accessSequence > right.accessSequence;
        }
    };

    struct Shard {
        mutable std::shared_mutex nodeMutex;
        std::unordered_map<std::string, PrefixTreeNode> nodes;
        // Child counts whose parent node is not currently present. This lets a later parent registration recover its
        // known child hint without retaining parent-to-child vectors.
        std::unordered_map<std::string, size_t> detachedChildCounts;
    };

    class ScopedShardPairLock {
    public:
        ScopedShardPairLock(Shard &first, size_t firstIndex, Shard &second, size_t secondIndex);

    private:
        std::unique_lock<std::shared_mutex> firstLock_;
        std::unique_lock<std::shared_mutex> secondLock_;
    };

    size_t GetShardIndex(const std::string &key) const;
    uint64_t NextGeneration();
    uint64_t NextAccessSequence();
    void UpdateMaxHeapSize(size_t heapSize);
    void PushHeapEntry(const PrefixTreeCandidate &candidate);

    std::array<Shard, kShardCount> shards_;
    std::atomic<uint64_t> nextGeneration_{0};
    std::atomic<uint64_t> nextAccessSequence_{0};
    std::atomic<size_t> nodeCount_{0};
    std::atomic<uint64_t> parentConflictCount_{0};
    std::atomic<uint64_t> staleHeapPopCount_{0};
    std::atomic<uint64_t> staleHeapInvalidationCount_{0};
    std::atomic<uint64_t> heapAccessRefreshCount_{0};
    std::atomic<uint64_t> heapPushCount_{0};
    std::atomic<uint64_t> heapPopCount_{0};
    std::atomic<uint64_t> touchUpdateCount_{0};
    mutable std::atomic<uint64_t> candidateValidationCount_{0};
    std::atomic<uint64_t> leafCandidateCount_{0};
    std::atomic<size_t> maxHeapSize_{0};
    mutable std::atomic<uint64_t> touchTimingSampleCount_{0};
    mutable std::atomic<uint64_t> touchTimingDurationNs_{0};
    mutable std::atomic<uint64_t> popTimingSampleCount_{0};
    mutable std::atomic<uint64_t> popTimingDurationNs_{0};
    mutable std::atomic<uint64_t> requeueTimingSampleCount_{0};
    mutable std::atomic<uint64_t> requeueTimingDurationNs_{0};
    mutable std::atomic<uint64_t> validationTimingSampleCount_{0};
    mutable std::atomic<uint64_t> validationTimingDurationNs_{0};
    mutable std::atomic<uint64_t> pushTimingSampleCount_{0};
    mutable std::atomic<uint64_t> pushTimingDurationNs_{0};
    mutable std::atomic<uint64_t> shardLockTimingSampleCount_{0};
    mutable std::atomic<uint64_t> shardLockWaitDurationNs_{0};
    mutable std::atomic<uint64_t> shardLockHoldDurationNs_{0};
    mutable std::atomic<uint64_t> heapLockTimingSampleCount_{0};
    mutable std::atomic<uint64_t> heapLockWaitDurationNs_{0};
    mutable std::atomic<uint64_t> heapLockHoldDurationNs_{0};
    mutable std::mutex heapMutex_;
    std::priority_queue<HeapEntry, std::vector<HeapEntry>, HeapEntryLater> heap_;
};

} // namespace mmc
} // namespace ock

#endif // MEM_FABRIC_MMC_PREFIX_TREE_INDEX_H
