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

#include "mmc_prefix_tree_index.h"

#include <chrono>
#include <functional>

namespace ock {
namespace mmc {

namespace {
using DiagnosticClock = std::chrono::steady_clock;

uint64_t ElapsedNs(const DiagnosticClock::time_point &start)
{
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(DiagnosticClock::now() - start).count());
}

bool ShouldSample(uint64_t &probeCount, uint64_t sampleInterval)
{
    return probeCount++ % sampleInterval == 0U;
}

class SampledDurationGuard {
public:
    SampledDurationGuard(bool sampled, std::atomic<uint64_t> &sampleCount, std::atomic<uint64_t> &durationNs)
        : sampled_(sampled), sampleCount_(sampleCount), durationNs_(durationNs),
          start_(sampled ? DiagnosticClock::now() : DiagnosticClock::time_point{})
    {}

    ~SampledDurationGuard()
    {
        if (!sampled_) {
            return;
        }
        sampleCount_.fetch_add(1, std::memory_order_relaxed);
        durationNs_.fetch_add(ElapsedNs(start_), std::memory_order_relaxed);
    }

private:
    bool sampled_;
    std::atomic<uint64_t> &sampleCount_;
    std::atomic<uint64_t> &durationNs_;
    DiagnosticClock::time_point start_;
};

template<typename Lock>
class SampledLockGuard {
public:
    SampledLockGuard(typename Lock::mutex_type &mutex, bool sampled, std::atomic<uint64_t> &sampleCount,
                     std::atomic<uint64_t> &waitDurationNs, std::atomic<uint64_t> &holdDurationNs)
        : lock_(mutex, std::defer_lock), sampled_(sampled), sampleCount_(sampleCount), waitDurationNs_(waitDurationNs),
          holdDurationNs_(holdDurationNs)
    {
        if (!sampled_) {
            lock_.lock();
            return;
        }
        const auto waitStart = DiagnosticClock::now();
        lock_.lock();
        sampleCount_.fetch_add(1, std::memory_order_relaxed);
        waitDurationNs_.fetch_add(ElapsedNs(waitStart), std::memory_order_relaxed);
        holdStart_ = DiagnosticClock::now();
    }

    ~SampledLockGuard()
    {
        if (sampled_) {
            holdDurationNs_.fetch_add(ElapsedNs(holdStart_), std::memory_order_relaxed);
        }
    }

private:
    Lock lock_;
    bool sampled_;
    std::atomic<uint64_t> &sampleCount_;
    std::atomic<uint64_t> &waitDurationNs_;
    std::atomic<uint64_t> &holdDurationNs_;
    DiagnosticClock::time_point holdStart_{};
};

using SampledMutexGuard = SampledLockGuard<std::unique_lock<std::mutex>>;
using SampledShardReadGuard = SampledLockGuard<std::shared_lock<std::shared_mutex>>;
using SampledShardWriteGuard = SampledLockGuard<std::unique_lock<std::shared_mutex>>;
} // namespace

PrefixTreeIndex::ScopedShardPairLock::ScopedShardPairLock(Shard &first, size_t firstIndex, Shard &second,
                                                          size_t secondIndex)
{
    if (firstIndex == secondIndex) {
        firstLock_ = std::unique_lock<std::shared_mutex>(first.nodeMutex);
        return;
    }
    if (firstIndex < secondIndex) {
        firstLock_ = std::unique_lock<std::shared_mutex>(first.nodeMutex);
        secondLock_ = std::unique_lock<std::shared_mutex>(second.nodeMutex);
        return;
    }
    firstLock_ = std::unique_lock<std::shared_mutex>(second.nodeMutex);
    secondLock_ = std::unique_lock<std::shared_mutex>(first.nodeMutex);
}

Result PrefixTreeIndex::RegisterPending(const std::string &key, const std::string &parentKey,
                                        PrefixTreeRegistration &registration)
{
    registration = {};
    if (key.empty() || key == parentKey) {
        return MMC_INVALID_PARAM;
    }

    const size_t keyShardIndex = GetShardIndex(key);
    const size_t parentShardIndex = parentKey.empty() ? keyShardIndex : GetShardIndex(parentKey);
    Shard &keyShard = shards_[keyShardIndex];
    Shard &parentShard = shards_[parentShardIndex];
    ScopedShardPairLock lock(keyShard, keyShardIndex, parentShard, parentShardIndex);

    const auto existing = keyShard.nodes.find(key);
    if (existing != keyShard.nodes.end()) {
        registration.generation = existing->second.generation;
        if (existing->second.parentKey == parentKey) {
            registration.status = PrefixTreeRegistrationStatus::EXISTING;
        } else {
            registration.status = PrefixTreeRegistrationStatus::PARENT_CONFLICT;
            parentConflictCount_.fetch_add(1, std::memory_order_relaxed);
        }
        return MMC_OK;
    }

    size_t childCountHint = 0;
    const auto detachedChildren = keyShard.detachedChildCounts.find(key);
    if (detachedChildren != keyShard.detachedChildCounts.end()) {
        childCountHint = detachedChildren->second;
        keyShard.detachedChildCounts.erase(detachedChildren);
    }
    const auto inserted =
        keyShard.nodes.try_emplace(key, parentKey, NextGeneration(), NextAccessSequence(), childCountHint);
    nodeCount_.fetch_add(1, std::memory_order_relaxed);

    if (!parentKey.empty()) {
        const auto parent = parentShard.nodes.find(parentKey);
        if (parent != parentShard.nodes.end()) {
            ++parent->second.childCountHint;
        } else {
            ++parentShard.detachedChildCounts[parentKey];
        }
    }

    registration.generation = inserted.first->second.generation;
    registration.status = PrefixTreeRegistrationStatus::INSERTED;
    return MMC_OK;
}

Result PrefixTreeIndex::MarkReady(const std::string &key, uint64_t &generation)
{
    const size_t shardIndex = GetShardIndex(key);
    Shard &shard = shards_[shardIndex];
    PrefixTreeCandidate candidate;
    {
        std::unique_lock<std::shared_mutex> lock(shard.nodeMutex);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end()) {
            return MMC_OBJECT_NOT_EXISTS;
        }
        node->second.ready = true;
        const uint64_t accessSequence = NextAccessSequence();
        node->second.lastAccessSequence.store(accessSequence, std::memory_order_relaxed);
        generation = node->second.generation;
        if (node->second.childCountHint == 0U && !node->second.heapEntryQueued.load(std::memory_order_relaxed)) {
            node->second.heapEntryQueued.store(true, std::memory_order_relaxed);
            candidate = {key, generation, accessSequence};
        }
    }
    if (!candidate.key.empty()) {
        PushHeapEntry(candidate);
    }
    return MMC_OK;
}

Result PrefixTreeIndex::Touch(const std::string &key)
{
    thread_local uint64_t timingProbeCount = 0;
    const bool sampled = ShouldSample(timingProbeCount, kTimingSampleInterval);
    SampledDurationGuard duration(sampled, touchTimingSampleCount_, touchTimingDurationNs_);
    const size_t shardIndex = GetShardIndex(key);
    Shard &shard = shards_[shardIndex];
    PrefixTreeCandidate candidate;
    {
        SampledShardReadGuard lock(shard.nodeMutex, sampled, shardLockTimingSampleCount_, shardLockWaitDurationNs_,
                                   shardLockHoldDurationNs_);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end()) {
            return MMC_OBJECT_NOT_EXISTS;
        }
        if (!node->second.ready) {
            return MMC_UNMATCHED_STATE;
        }
        // Shared Touch calls may reserve access sequences out of order, so recency must only move forward. Make a
        // single publish attempt: if another touch wins the race, its sequence is already in the node, so the stored
        // value is an approximate (monotonic, never decreasing) maximum instead of an exact one.
        const uint64_t nextSequence = NextAccessSequence();
        uint64_t accessSequence = node->second.lastAccessSequence.load(std::memory_order_relaxed);
        if (accessSequence < nextSequence) {
            node->second.lastAccessSequence.compare_exchange_strong(accessSequence, nextSequence,
                                                                   std::memory_order_relaxed,
                                                                   std::memory_order_relaxed);
        }
        accessSequence = node->second.lastAccessSequence.load(std::memory_order_relaxed);
        touchUpdateCount_.fetch_add(1, std::memory_order_relaxed);
        bool expected = false;
        if (node->second.childCountHint == 0U &&
            node->second.heapEntryQueued.compare_exchange_strong(expected, true, std::memory_order_relaxed,
                                                                 std::memory_order_relaxed)) {
            candidate = {key, node->second.generation, accessSequence};
        }
    }
    if (!candidate.key.empty()) {
        PushHeapEntry(candidate);
    }
    return MMC_OK;
}

Result PrefixTreeIndex::GetSnapshot(const std::string &key, PrefixTreeNodeSnapshot &snapshot) const
{
    const Shard &shard = shards_[GetShardIndex(key)];
    std::shared_lock<std::shared_mutex> lock(shard.nodeMutex);
    const auto node = shard.nodes.find(key);
    if (node == shard.nodes.end()) {
        return MMC_OBJECT_NOT_EXISTS;
    }
    snapshot.parentKey = node->second.parentKey;
    snapshot.generation = node->second.generation;
    snapshot.lastAccessSequence = node->second.lastAccessSequence.load(std::memory_order_relaxed);
    snapshot.childCountHint = node->second.childCountHint;
    snapshot.ready = node->second.ready;
    return MMC_OK;
}

Result PrefixTreeIndex::RemoveIfGeneration(const std::string &key, uint64_t generation)
{
    const size_t keyShardIndex = GetShardIndex(key);
    Shard &keyShard = shards_[keyShardIndex];
    std::string parentKey;
    {
        std::shared_lock<std::shared_mutex> lock(keyShard.nodeMutex);
        const auto node = keyShard.nodes.find(key);
        if (node == keyShard.nodes.end()) {
            return MMC_OBJECT_NOT_EXISTS;
        }
        if (node->second.generation != generation) {
            return MMC_UNMATCHED_STATE;
        }
        parentKey = node->second.parentKey;
    }

    const size_t parentShardIndex = parentKey.empty() ? keyShardIndex : GetShardIndex(parentKey);
    Shard &parentShard = shards_[parentShardIndex];
    PrefixTreeCandidate exposedParent;
    {
        ScopedShardPairLock lock(keyShard, keyShardIndex, parentShard, parentShardIndex);
        const auto node = keyShard.nodes.find(key);
        if (node == keyShard.nodes.end()) {
            return MMC_OBJECT_NOT_EXISTS;
        }
        if (node->second.generation != generation || node->second.parentKey != parentKey) {
            return MMC_UNMATCHED_STATE;
        }

        if (node->second.childCountHint != 0U) {
            // A later registration of this key reads detached child counts from keyShard, not from its parent's shard.
            keyShard.detachedChildCounts[key] += node->second.childCountHint;
        }
        if (!parentKey.empty()) {
            const auto parent = parentShard.nodes.find(parentKey);
            if (parent != parentShard.nodes.end()) {
                if (parent->second.childCountHint != 0U) {
                    --parent->second.childCountHint;
                }
                if (parent->second.ready && parent->second.childCountHint == 0U &&
                    !parent->second.heapEntryQueued.load(std::memory_order_relaxed)) {
                    parent->second.heapEntryQueued.store(true, std::memory_order_relaxed);
                    exposedParent = {parentKey, parent->second.generation,
                                     parent->second.lastAccessSequence.load(std::memory_order_relaxed)};
                }
            } else {
                const auto detachedChildren = parentShard.detachedChildCounts.find(parentKey);
                if (detachedChildren != parentShard.detachedChildCounts.end()) {
                    if (detachedChildren->second > 1U) {
                        --detachedChildren->second;
                    } else {
                        parentShard.detachedChildCounts.erase(detachedChildren);
                    }
                }
            }
        }
        keyShard.nodes.erase(node);
        nodeCount_.fetch_sub(1, std::memory_order_relaxed);
    }
    if (!exposedParent.key.empty()) {
        PushHeapEntry(exposedParent);
    }
    return MMC_OK;
}

bool PrefixTreeIndex::PopLeafCandidate(PrefixTreeCandidate &candidate, size_t maxHeapPops, size_t *heapPops)
{
    thread_local uint64_t timingProbeCount = 0;
    const bool sampled = ShouldSample(timingProbeCount, kTimingSampleInterval);
    SampledDurationGuard duration(sampled, popTimingSampleCount_, popTimingDurationNs_);
    candidate = {};
    size_t inspected = 0;
    while (inspected < maxHeapPops) {
        HeapEntry entry;
        {
            SampledMutexGuard lock(heapMutex_, sampled, heapLockTimingSampleCount_, heapLockWaitDurationNs_,
                                   heapLockHoldDurationNs_);
            if (heap_.empty()) {
                if (heapPops != nullptr) {
                    *heapPops = inspected;
                }
                return false;
            }
            entry = heap_.top();
            heap_.pop();
            heapPopCount_.fetch_add(1, std::memory_order_relaxed);
            ++inspected;
        }

        PrefixTreeCandidate refreshedCandidate;
        Shard &shard = shards_[GetShardIndex(entry.key)];
        {
            SampledShardWriteGuard lock(shard.nodeMutex, sampled, shardLockTimingSampleCount_, shardLockWaitDurationNs_,
                                        shardLockHoldDurationNs_);
            const auto node = shard.nodes.find(entry.key);
            if (node == shard.nodes.end() || node->second.generation != entry.generation) {
                staleHeapPopCount_.fetch_add(1, std::memory_order_relaxed);
                staleHeapInvalidationCount_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            // This is the node's single queued entry. A recreated node has a different generation and is handled by
            // the branch above, leaving its own queued entry intact.
            node->second.heapEntryQueued.store(false, std::memory_order_relaxed);
            if (!node->second.ready || node->second.childCountHint != 0U) {
                staleHeapPopCount_.fetch_add(1, std::memory_order_relaxed);
                staleHeapInvalidationCount_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            const uint64_t accessSequence = node->second.lastAccessSequence.load(std::memory_order_relaxed);
            if (accessSequence != entry.accessSequence) {
                node->second.heapEntryQueued.store(true, std::memory_order_relaxed);
                refreshedCandidate = {entry.key, entry.generation, accessSequence};
            } else {
                candidate = {entry.key, entry.generation, entry.accessSequence};
            }
        }
        if (!refreshedCandidate.key.empty()) {
            heapAccessRefreshCount_.fetch_add(1, std::memory_order_relaxed);
            PushHeapEntry(refreshedCandidate);
            continue;
        }
        leafCandidateCount_.fetch_add(1, std::memory_order_relaxed);
        if (heapPops != nullptr) {
            *heapPops = inspected;
        }
        return true;
    }
    if (heapPops != nullptr) {
        *heapPops = inspected;
    }
    return false;
}

void PrefixTreeIndex::RequeueCandidate(const PrefixTreeCandidate &candidate)
{
    thread_local uint64_t timingProbeCount = 0;
    const bool sampled = ShouldSample(timingProbeCount, kTimingSampleInterval);
    SampledDurationGuard duration(sampled, requeueTimingSampleCount_, requeueTimingDurationNs_);
    if (candidate.key.empty()) {
        return;
    }
    PrefixTreeCandidate requeuedCandidate;
    Shard &shard = shards_[GetShardIndex(candidate.key)];
    {
        SampledShardWriteGuard lock(shard.nodeMutex, sampled, shardLockTimingSampleCount_, shardLockWaitDurationNs_,
                                    shardLockHoldDurationNs_);
        const auto node = shard.nodes.find(candidate.key);
        if (node != shard.nodes.end() && node->second.generation == candidate.generation &&
            node->second.lastAccessSequence.load(std::memory_order_relaxed) == candidate.accessSequence &&
            node->second.ready && node->second.childCountHint == 0U &&
            !node->second.heapEntryQueued.load(std::memory_order_relaxed)) {
            node->second.heapEntryQueued.store(true, std::memory_order_relaxed);
            requeuedCandidate = candidate;
        }
    }
    if (!requeuedCandidate.key.empty()) {
        PushHeapEntry(requeuedCandidate);
    }
}

bool PrefixTreeIndex::IsCurrentReadyLeaf(const PrefixTreeCandidate &candidate) const
{
    thread_local uint64_t timingProbeCount = 0;
    const bool sampled = ShouldSample(timingProbeCount, kTimingSampleInterval);
    SampledDurationGuard duration(sampled, validationTimingSampleCount_, validationTimingDurationNs_);
    candidateValidationCount_.fetch_add(1, std::memory_order_relaxed);
    if (candidate.key.empty()) {
        return false;
    }
    const Shard &shard = shards_[GetShardIndex(candidate.key)];
    SampledShardReadGuard lock(shard.nodeMutex, sampled, shardLockTimingSampleCount_, shardLockWaitDurationNs_,
                               shardLockHoldDurationNs_);
    const auto node = shard.nodes.find(candidate.key);
    return node != shard.nodes.end() && node->second.generation == candidate.generation &&
           node->second.lastAccessSequence.load(std::memory_order_relaxed) == candidate.accessSequence &&
           node->second.ready && node->second.childCountHint == 0U;
}

PrefixTreeIndexStats PrefixTreeIndex::GetStats() const
{
    PrefixTreeIndexStats stats;
    stats.nodeCount = nodeCount_.load(std::memory_order_relaxed);
    std::vector<std::string> parentKeys;
    parentKeys.reserve(stats.nodeCount);
    for (const auto &shard : shards_) {
        std::shared_lock<std::shared_mutex> lock(shard.nodeMutex);
        for (const auto &[key, node] : shard.nodes) {
            (void)key;
            if (node.ready && node.childCountHint == 0U) {
                ++stats.readyLeafCount;
            }
            if (node.heapEntryQueued.load(std::memory_order_relaxed)) {
                ++stats.queuedLeafCount;
            }
            if (!node.parentKey.empty()) {
                parentKeys.push_back(node.parentKey);
            }
        }
    }
    for (const auto &parentKey : parentKeys) {
        PrefixTreeNodeSnapshot parentSnapshot;
        if (GetSnapshot(parentKey, parentSnapshot) != MMC_OK) {
            ++stats.orphanCount;
        }
    }
    stats.parentConflictCount = parentConflictCount_.load(std::memory_order_relaxed);
    stats.staleHeapPopCount = staleHeapPopCount_.load(std::memory_order_relaxed);
    stats.staleHeapInvalidationCount = staleHeapInvalidationCount_.load(std::memory_order_relaxed);
    stats.heapAccessRefreshCount = heapAccessRefreshCount_.load(std::memory_order_relaxed);
    stats.heapPushCount = heapPushCount_.load(std::memory_order_relaxed);
    stats.heapPopCount = heapPopCount_.load(std::memory_order_relaxed);
    stats.touchUpdateCount = touchUpdateCount_.load(std::memory_order_relaxed);
    stats.candidateValidationCount = candidateValidationCount_.load(std::memory_order_relaxed);
    stats.leafCandidateCount = leafCandidateCount_.load(std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lock(heapMutex_);
        stats.heapSize = heap_.size();
    }
    stats.maxHeapSize = maxHeapSize_.load(std::memory_order_relaxed);
    stats.timingSampleInterval = kTimingSampleInterval;
    stats.touchTimingSampleCount = touchTimingSampleCount_.load(std::memory_order_relaxed);
    stats.touchTimingDurationNs = touchTimingDurationNs_.load(std::memory_order_relaxed);
    stats.popTimingSampleCount = popTimingSampleCount_.load(std::memory_order_relaxed);
    stats.popTimingDurationNs = popTimingDurationNs_.load(std::memory_order_relaxed);
    stats.requeueTimingSampleCount = requeueTimingSampleCount_.load(std::memory_order_relaxed);
    stats.requeueTimingDurationNs = requeueTimingDurationNs_.load(std::memory_order_relaxed);
    stats.validationTimingSampleCount = validationTimingSampleCount_.load(std::memory_order_relaxed);
    stats.validationTimingDurationNs = validationTimingDurationNs_.load(std::memory_order_relaxed);
    stats.pushTimingSampleCount = pushTimingSampleCount_.load(std::memory_order_relaxed);
    stats.pushTimingDurationNs = pushTimingDurationNs_.load(std::memory_order_relaxed);
    stats.shardLockTimingSampleCount = shardLockTimingSampleCount_.load(std::memory_order_relaxed);
    stats.shardLockWaitDurationNs = shardLockWaitDurationNs_.load(std::memory_order_relaxed);
    stats.shardLockHoldDurationNs = shardLockHoldDurationNs_.load(std::memory_order_relaxed);
    stats.heapLockTimingSampleCount = heapLockTimingSampleCount_.load(std::memory_order_relaxed);
    stats.heapLockWaitDurationNs = heapLockWaitDurationNs_.load(std::memory_order_relaxed);
    stats.heapLockHoldDurationNs = heapLockHoldDurationNs_.load(std::memory_order_relaxed);
    return stats;
}

size_t PrefixTreeIndex::GetShardIndex(const std::string &key) const
{
    return std::hash<std::string>{}(key) % kShardCount;
}

uint64_t PrefixTreeIndex::NextGeneration()
{
    return nextGeneration_.fetch_add(1, std::memory_order_relaxed) + 1U;
}

uint64_t PrefixTreeIndex::NextAccessSequence()
{
    return nextAccessSequence_.fetch_add(1, std::memory_order_relaxed) + 1U;
}

void PrefixTreeIndex::UpdateMaxHeapSize(size_t heapSize)
{
    size_t currentMax = maxHeapSize_.load(std::memory_order_relaxed);
    while (currentMax < heapSize &&
           !maxHeapSize_.compare_exchange_weak(currentMax, heapSize, std::memory_order_relaxed)) {}
}

void PrefixTreeIndex::PushHeapEntry(const PrefixTreeCandidate &candidate)
{
    thread_local uint64_t timingProbeCount = 0;
    const bool sampled = ShouldSample(timingProbeCount, kTimingSampleInterval);
    SampledDurationGuard duration(sampled, pushTimingSampleCount_, pushTimingDurationNs_);
    SampledMutexGuard lock(heapMutex_, sampled, heapLockTimingSampleCount_, heapLockWaitDurationNs_,
                           heapLockHoldDurationNs_);
    heap_.push({candidate.key, candidate.generation, candidate.accessSequence});
    UpdateMaxHeapSize(heap_.size());
    heapPushCount_.fetch_add(1, std::memory_order_relaxed);
}

} // namespace mmc
} // namespace ock
