/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 * MemCache_Hybrid is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#ifndef MF_HYBRID_MMC_META_CONTAINER_TREE_H
#define MF_HYBRID_MMC_META_CONTAINER_TREE_H

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "mmc_mem_obj_meta.h"
#include "mmc_meta_container.h"
#include "mmc_rwlock.h"

namespace ock {
namespace mmc {

constexpr size_t kTreePlacementCount = static_cast<size_t>(MEDIA_NONE) + 1U;
constexpr size_t kTreeHeapCount = static_cast<size_t>(MEDIA_NONE);
constexpr size_t kTreeHeapCompactionFactor = 2U;
constexpr size_t kTreeHeapCompactionSlack = 64U;
constexpr size_t kTreeCandidateReserveLimit = 1024U;

// Tree-only metadata container: reads perform only a sharded map lookup. Structural and media lifecycle changes keep
// global heaps ordered by the FIFO sequence of ready nodes that have no direct child in the same medium.
template<typename Key, typename Value>
class MmcMetaContainerTree : public MmcMetaContainer<Key, Value> {
public:
    explicit MmcMetaContainerTree(std::function<MediaType(const Value &)> getTypeFunc, uint32_t shardCount)
        : getTypeFunc_(std::move(getTypeFunc))
    {
        const uint32_t actualShardCount = std::max(shardCount, 1U);
        shards_.reserve(actualShardCount);
        for (uint32_t index = 0; index < actualShardCount; ++index) {
            shards_.emplace_back(std::make_unique<Shard>());
        }
    }

    Result Insert(const Key &key, const Value &value) override
    {
        CompactHeapIfRequested();
        const MediaType media = GetValueMedia(value);
        if (!IsPlacementMedia(media) || media == MEDIA_NONE) {
            MMC_LOG_ERROR("Tree insert failed, key=" << key << ", invalid media=" << static_cast<int>(media));
            return MMC_ERROR;
        }

        Shard &shard = ShardOf(key);
        MmcWriteGuard guard(shard.lock);
        if (shard.nodes.find(key) != shard.nodes.end()) {
            return MMC_DUPLICATED_OBJECT;
        }

        TreeNode node(value, media, NextGeneration());
        const auto detached = shard.detachedChildren.find(key);
        if (detached != shard.detachedChildren.end()) {
            node.totalChildCount = detached->second.total;
            node.childCountByMedia = detached->second.byMedia;
            shard.detachedChildren.erase(detached);
        }
        shard.nodes.emplace(key, std::move(node));
        ++shard.mediaCounts[PlacementIndex(media)];
        nodeCount_.fetch_add(1U, std::memory_order_relaxed);
        return MMC_OK;
    }

    Result Get(const Key &key, Value &value) override
    {
        Shard &shard = ShardOf(key);
        MmcReadGuard guard(shard.lock);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end()) {
            return MMC_UNMATCHED_KEY;
        }
        value = node->second.value;
        return MMC_OK;
    }

    Result Erase(const Key &key) override
    {
        Value ignored;
        return Erase(key, ignored);
    }

    Result Erase(const Key &key, Value &value) override
    {
        return EraseInternal(key, nullptr, {}, &value);
    }

    Result EraseIfMatch(const Key &key, const Value &expected) override
    {
        return EraseInternal(key, &expected, {}, nullptr);
    }

    Result EraseIfEmpty(const Key &key, std::function<bool(const Value &)> isEmptyFunc) override
    {
        return EraseInternal(key, nullptr, std::move(isEmptyFunc), nullptr);
    }

    Result EraseAll(std::function<void(const Key &, const Value &)> removeFunc) override
    {
        std::vector<std::pair<Key, Value>> snapshot;
        SnapshotEntries(snapshot);
        for (const auto &entry : snapshot) {
            removeFunc(entry.first, entry.second);
            (void)EraseIfMatch(entry.first, entry.second);
        }
        return MMC_OK;
    }

    void EraseIf(std::function<bool(const Key &, const Value &)> matchFunc) override
    {
        std::vector<Key> keys;
        GetAllKeys(keys);
        for (const auto &key : keys) {
            auto predicate = [&key, &matchFunc](const Value &value) { return matchFunc(key, value); };
            (void)EraseInternal(key, nullptr, predicate, nullptr);
        }
    }

    void IterateIf(std::function<bool(const Key &, const Value &)> matchFunc,
                   std::map<Key, Value> &matchedValues) override
    {
        for (const auto &shardPtr : shards_) {
            MmcReadGuard guard(shardPtr->lock);
            for (const auto &entry : shardPtr->nodes) {
                if (matchFunc(entry.first, entry.second.value)) {
                    matchedValues.emplace(entry.first, entry.second.value);
                }
            }
        }
    }

    void GetAllKeys(std::vector<Key> &keys) override
    {
        for (const auto &shardPtr : shards_) {
            MmcReadGuard guard(shardPtr->lock);
            keys.reserve(keys.size() + shardPtr->nodes.size());
            for (const auto &entry : shardPtr->nodes) {
                keys.push_back(entry.first);
            }
        }
    }

    size_t GetKeyCount() override
    {
        size_t count = 0;
        for (const auto &shardPtr : shards_) {
            MmcReadGuard guard(shardPtr->lock);
            count += shardPtr->nodes.size();
        }
        return count;
    }

    size_t GetKeyCount(MediaType mediaType) override
    {
        if (!IsEvictableMedia(mediaType)) {
            return 0;
        }
        size_t count = 0;
        for (const auto &shardPtr : shards_) {
            MmcReadGuard guard(shardPtr->lock);
            count += shardPtr->mediaCounts[PlacementIndex(mediaType)];
        }
        return count;
    }

    std::vector<Key> GetEvictCandidateKeys(MediaType mediaType, size_t count) override
    {
        std::vector<Key> keys;
        if (!IsEvictableMedia(mediaType) || count == 0U || shards_.empty()) {
            return keys;
        }

        CompactHeapIfRequested();
        keys.reserve(std::min(count, kTreeCandidateReserveLimit));
        std::unordered_set<Key> selected;
        std::vector<Candidate> rotatedCandidates;
        const size_t inspectCount = GetHeapSize(mediaType);
        rotatedCandidates.reserve(std::min(inspectCount, count));
        for (size_t inspected = 0; inspected < inspectCount && keys.size() < count; ++inspected) {
            Candidate candidate;
            if (!PopHeapCandidate(mediaType, candidate)) {
                break;
            }
            Shard &shard = ShardOf(candidate.key);
            MmcWriteGuard guard(shard.lock);
            const auto node = shard.nodes.find(candidate.key);
            if (!IsCurrentCandidate(shard, node, candidate, mediaType)) {
                continue;
            }

            // Candidate snapshots are also used by synchronous capacity recovery. Move every returned entry to the
            // newest normal position so a blocked key cannot monopolize the global heap on the next snapshot.
            ++node->second.queueVersion;
            node->second.candidateSequence = NextCandidateSequence();
            node->second.candidatePriority = false;
            candidate.queueVersion = node->second.queueVersion;
            candidate.sequence = node->second.candidateSequence;
            candidate.priority = false;
            rotatedCandidates.push_back(std::move(candidate));
            if (selected.emplace(node->first).second) {
                keys.push_back(node->first);
            }
        }
        PushHeapCandidates(rotatedCandidates, mediaType);
        return keys;
    }

    // Tree mode deliberately performs no read-side recency maintenance.
    Result Promote(const Key &key) override
    {
        Shard &shard = ShardOf(key);
        MmcReadGuard guard(shard.lock);
        return shard.nodes.find(key) == shard.nodes.end() ? MMC_UNMATCHED_KEY : MMC_OK;
    }

    Result Demote(const Key &key) override
    {
        return DemoteInternal(key, nullptr);
    }

    Result DemoteIfMatch(const Key &key, const Value &expected) override
    {
        return DemoteInternal(key, &expected);
    }

    MediaType GetMediaType(const Key &key) override
    {
        Shard &shard = ShardOf(key);
        MmcReadGuard guard(shard.lock);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end() || !IsEvictableMedia(node->second.currentMedia)) {
            return MEDIA_NONE;
        }
        return node->second.currentMedia;
    }

    Result InsertLru(const Key &key, MediaType type) override
    {
        return UpdateMediaInternal(key, nullptr, type, MEDIA_NONE, false);
    }

    Result InsertLruIfMatch(const Key &key, const Value &expected, MediaType type) override
    {
        return UpdateMediaInternal(key, &expected, type, MEDIA_NONE, false);
    }

    Result RemoveFromLru(const Key &key, MediaType type) override
    {
        return UpdateMediaInternal(key, nullptr, MEDIA_NONE, type, true);
    }

    Result RegisterEvictionParentIfMatch(const Key &key, const Value &expected, const Key &parentKey) override
    {
        CompactHeapIfRequested();
        if (key == parentKey) {
            return MMC_INVALID_PARAM;
        }

        while (true) {
            uint64_t generation = 0;
            {
                Shard &keyShard = ShardOf(key);
                MmcReadGuard guard(keyShard.lock);
                const auto node = keyShard.nodes.find(key);
                if (node == keyShard.nodes.end()) {
                    return MMC_UNMATCHED_KEY;
                }
                generation = node->second.generation;
            }

            const size_t keyShardIndex = ShardIndex(key);
            const size_t parentShardIndex = parentKey.empty() ? keyShardIndex : ShardIndex(parentKey);
            Shard &keyShard = *shards_[keyShardIndex];
            Shard &parentShard = *shards_[parentShardIndex];
            ScopedShardPairWriteLock guard(keyShard, keyShardIndex, parentShard, parentShardIndex);
            const auto node = keyShard.nodes.find(key);
            if (node == keyShard.nodes.end()) {
                return MMC_UNMATCHED_KEY;
            }
            if (node->second.generation != generation) {
                continue;
            }
            if (!(node->second.value == expected)) {
                return MMC_UNMATCHED_KEY;
            }
            if (node->second.parentAssigned) {
                return node->second.parentKey == parentKey ? MMC_OK : MMC_UNMATCHED_STATE;
            }

            node->second.parentAssigned = true;
            node->second.parentKey = parentKey;
            if (!parentKey.empty()) {
                IncrementParentChild(parentShard, parentKey, node->second.currentMedia);
            }
            return MMC_OK;
        }
    }

    Result MarkEvictionReadyIfMatch(const Key &key, const Value &expected) override
    {
        CompactHeapIfRequested();
        Shard &shard = ShardOf(key);
        MmcWriteGuard guard(shard.lock);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end() || !(node->second.value == expected)) {
            return MMC_UNMATCHED_KEY;
        }
        node->second.ready = true;
        RefreshCandidate(shard, node->first, node->second);
        return MMC_OK;
    }

    size_t EvictPreferredCandidates(const std::vector<Key> &keys,
                                    std::function<EvictResult(const Key &, const Value &, MediaType)> moveFunc,
                                    MediaType mediaType, uint32_t yieldInterval = 0,
                                    uint32_t yieldDurationUs = 0) override
    {
        if (!IsEvictableMedia(mediaType)) {
            return 0;
        }
        size_t evicted = 0;
        size_t attempted = 0;
        for (const auto &key : keys) {
            PreparedCandidate prepared;
            if (!PrepareSpecificCandidate(key, mediaType, prepared)) {
                continue;
            }
            ++attempted;
            if (EvictPreparedCandidate(prepared, moveFunc)) {
                ++evicted;
            }
            MaybeYield(attempted, yieldInterval, yieldDurationUs);
        }
        return evicted;
    }

    void MultiLevelElimination(const std::vector<std::pair<uint16_t, uint16_t>> &evictWatermarks,
                               const std::vector<MediaType> &needEvictList,
                               const std::vector<uint16_t> &nowMemoryThresholds,
                               std::function<EvictResult(const Key &, const Value &, MediaType)> moveFunc,
                               uint32_t yieldInterval = 0, uint32_t yieldDurationUs = 0,
                               std::function<std::vector<Key>(MediaType, size_t)> preferredKeyProvider = {},
                               std::function<void(size_t, size_t, size_t)> preferredEvictionReporter = {}) override
    {
        (void)preferredKeyProvider;
        (void)preferredEvictionReporter;
        for (size_t index = 0; index < needEvictList.size(); ++index) {
            const MediaType media = needEvictList[index];
            if (!IsEvictableMedia(media)) {
                continue;
            }
            const uint16_t high = evictWatermarks[media].first;
            const uint16_t low = evictWatermarks[media].second;
            const uint16_t current = nowMemoryThresholds[index];
            if (high == 0U || current <= low) {
                continue;
            }

            const size_t candidateCount = GetKeyCount(media);
            if (candidateCount == 0U) {
                continue;
            }
            const size_t target = std::max(
                std::min(candidateCount * static_cast<size_t>(current - low) / high, candidateCount), size_t{1});

            size_t evicted = 0;
            size_t attempted = 0;
            size_t consecutiveFailures = 0;
            while (evicted < target && consecutiveFailures < candidateCount) {
                PreparedCandidate prepared;
                if (!PrepareNextCandidate(media, prepared)) {
                    break;
                }
                ++attempted;
                if (EvictPreparedCandidate(prepared, moveFunc)) {
                    ++evicted;
                    consecutiveFailures = 0;
                } else {
                    ++consecutiveFailures;
                }
                MaybeYield(attempted, yieldInterval, yieldDurationUs);
            }
            MMC_LOG_INFO("Tree eviction removed " << evicted << " keys from " << media << ", target=" << target);
        }
    }

    size_t EvictDefragTargets(const std::vector<Key> &keys,
                              std::function<EvictResult(const Key &, const Value &, MediaType)> moveFunc,
                              MediaType mediaType, uint32_t yieldInterval = 0,
                              uint32_t yieldDurationUs = 0) override
    {
        return EvictPreferredCandidates(keys, std::move(moveFunc), mediaType, yieldInterval, yieldDurationUs);
    }

private:
    struct Candidate {
        Key key;
        uint64_t generation{0};
        uint64_t queueVersion{0};
        uint64_t sequence{0};
        bool priority{false};
    };

    struct CandidateLater {
        bool operator()(const Candidate &left, const Candidate &right) const
        {
            if (left.priority != right.priority) {
                return !left.priority && right.priority;
            }
            return left.priority ? left.sequence < right.sequence : left.sequence > right.sequence;
        }
    };

    using CandidateHeap = std::priority_queue<Candidate, std::vector<Candidate>, CandidateLater>;

    struct ChildCounts {
        uint32_t total{0};
        std::array<uint32_t, kTreePlacementCount> byMedia{};

        bool Empty() const
        {
            return total == 0U;
        }
    };

    struct TreeNode {
        TreeNode(const Value &entryValue, MediaType media, uint64_t entryGeneration)
            : value(entryValue), currentMedia(media), generation(entryGeneration)
        {}

        Value value;
        Key parentKey;
        MediaType currentMedia{MEDIA_NONE};
        uint32_t totalChildCount{0};
        std::array<uint32_t, kTreePlacementCount> childCountByMedia{};
        uint64_t generation{0};
        uint64_t queueVersion{0};
        uint64_t candidateSequence{0};
        MediaType queuedMedia{MEDIA_NONE};
        bool parentAssigned{false};
        bool ready{false};
        bool candidateQueued{false};
        bool candidatePriority{false};
        bool evictionInProgress{false};
        bool priorityEviction{false};
    };

    struct Shard {
        MmcReadWriteLock lock;
        std::unordered_map<Key, TreeNode> nodes;
        std::unordered_map<Key, ChildCounts> detachedChildren;
        std::array<size_t, kTreePlacementCount> mediaCounts{};
    };

    class ScopedShardPairWriteLock {
    public:
        ScopedShardPairWriteLock(Shard &first, size_t firstIndex, Shard &second, size_t secondIndex)
        {
            if (firstIndex == secondIndex) {
                first_ = &first.lock;
                first_->LockWrite();
                return;
            }
            if (firstIndex < secondIndex) {
                first_ = &first.lock;
                second_ = &second.lock;
            } else {
                first_ = &second.lock;
                second_ = &first.lock;
            }
            first_->LockWrite();
            second_->LockWrite();
        }

        ~ScopedShardPairWriteLock()
        {
            if (second_ != nullptr) {
                second_->UnLock();
            }
            if (first_ != nullptr) {
                first_->UnLock();
            }
        }

        ScopedShardPairWriteLock(const ScopedShardPairWriteLock &) = delete;
        ScopedShardPairWriteLock &operator=(const ScopedShardPairWriteLock &) = delete;

    private:
        MmcReadWriteLock *first_{nullptr};
        MmcReadWriteLock *second_{nullptr};
    };

    class ScopedAllShardWriteLock {
    public:
        explicit ScopedAllShardWriteLock(const std::vector<std::unique_ptr<Shard>> &shards)
        {
            locks_.reserve(shards.size());
            for (const auto &shard : shards) {
                shard->lock.LockWrite();
                locks_.push_back(&shard->lock);
            }
        }

        ~ScopedAllShardWriteLock()
        {
            for (auto iter = locks_.rbegin(); iter != locks_.rend(); ++iter) {
                (*iter)->UnLock();
            }
        }

        ScopedAllShardWriteLock(const ScopedAllShardWriteLock &) = delete;
        ScopedAllShardWriteLock &operator=(const ScopedAllShardWriteLock &) = delete;

    private:
        std::vector<MmcReadWriteLock *> locks_;
    };

    struct PreparedCandidate {
        Key key;
        Key parentKey;
        MediaType media{MEDIA_NONE};
        uint64_t generation{0};
        uint64_t queueVersion{0};
    };

    static bool IsPlacementMedia(MediaType media)
    {
        return media >= MEDIA_HBM && media <= MEDIA_NONE;
    }

    static bool IsEvictableMedia(MediaType media)
    {
        return media == MEDIA_HBM || media == MEDIA_DRAM;
    }

    static size_t PlacementIndex(MediaType media)
    {
        return static_cast<size_t>(media);
    }

    static size_t HeapIndex(MediaType media)
    {
        return static_cast<size_t>(media);
    }

    static bool IsEligible(const TreeNode &node)
    {
        return node.ready && !node.evictionInProgress && IsEvictableMedia(node.currentMedia) &&
               node.childCountByMedia[PlacementIndex(node.currentMedia)] == 0U;
    }

    void InvalidateCandidate(TreeNode &node)
    {
        if (node.candidateQueued) {
            node.candidateQueued = false;
            node.queuedMedia = MEDIA_NONE;
            node.candidateSequence = 0U;
            node.candidatePriority = false;
            ++node.queueVersion;
        }
    }

    void RefreshCandidate(Shard &, const Key &key, TreeNode &node, bool forceBack = false)
    {
        const bool eligible = IsEligible(node);
        if (node.candidateQueued && (!eligible || node.queuedMedia != node.currentMedia)) {
            InvalidateCandidate(node);
        }
        if (!eligible || node.candidateQueued) {
            return;
        }

        ++node.queueVersion;
        node.candidateQueued = true;
        node.queuedMedia = node.currentMedia;
        node.candidateSequence = NextCandidateSequence();
        node.candidatePriority = node.priorityEviction && !forceBack;
        PushHeapCandidate(
            Candidate{key, node.generation, node.queueVersion, node.candidateSequence, node.candidatePriority},
            node.currentMedia);
    }

    void PushHeapCandidate(Candidate candidate, MediaType media)
    {
        std::lock_guard<std::mutex> guard(heapMutex_);
        auto &heap = leafHeaps_[HeapIndex(media)];
        heap.push(std::move(candidate));
        const size_t compactThreshold = nodeCount_.load(std::memory_order_relaxed) * kTreeHeapCompactionFactor +
                                        kTreeHeapCompactionSlack;
        if (heap.size() > compactThreshold) {
            heapCompactionRequested_.store(true, std::memory_order_relaxed);
        }
    }

    bool PopHeapCandidate(MediaType media, Candidate &candidate)
    {
        std::lock_guard<std::mutex> guard(heapMutex_);
        auto &heap = leafHeaps_[HeapIndex(media)];
        if (heap.empty()) {
            return false;
        }
        candidate = heap.top();
        heap.pop();
        return true;
    }

    size_t GetHeapSize(MediaType media)
    {
        std::lock_guard<std::mutex> guard(heapMutex_);
        return leafHeaps_[HeapIndex(media)].size();
    }

    void PushHeapCandidates(std::vector<Candidate> &candidates, MediaType media)
    {
        if (candidates.empty()) {
            return;
        }
        std::lock_guard<std::mutex> guard(heapMutex_);
        auto &heap = leafHeaps_[HeapIndex(media)];
        for (auto &candidate : candidates) {
            heap.push(std::move(candidate));
        }
        const size_t compactThreshold = nodeCount_.load(std::memory_order_relaxed) * kTreeHeapCompactionFactor +
                                        kTreeHeapCompactionSlack;
        if (heap.size() > compactThreshold) {
            heapCompactionRequested_.store(true, std::memory_order_relaxed);
        }
    }

    void CompactHeapIfRequested()
    {
        if (!heapCompactionRequested_.load(std::memory_order_relaxed)) {
            return;
        }
        std::unique_lock<std::mutex> compactGuard(heapCompactionMutex_, std::try_to_lock);
        if (!compactGuard.owns_lock() || !heapCompactionRequested_.exchange(false, std::memory_order_relaxed)) {
            return;
        }

        ScopedAllShardWriteLock shardGuard(shards_);
        std::lock_guard<std::mutex> heapGuard(heapMutex_);
        std::array<CandidateHeap, kTreeHeapCount> compacted;
        for (const auto &shard : shards_) {
            for (const auto &entry : shard->nodes) {
                const TreeNode &node = entry.second;
                if (!node.candidateQueued || node.queuedMedia != node.currentMedia || !IsEligible(node)) {
                    continue;
                }
                compacted[HeapIndex(node.currentMedia)].push(
                    {entry.first, node.generation, node.queueVersion, node.candidateSequence, node.candidatePriority});
            }
        }
        leafHeaps_.swap(compacted);
    }

    static void IncrementCounts(uint32_t &total, std::array<uint32_t, kTreePlacementCount> &byMedia,
                                MediaType media)
    {
        ++total;
        ++byMedia[PlacementIndex(media)];
    }

    static void DecrementCounts(uint32_t &total, std::array<uint32_t, kTreePlacementCount> &byMedia,
                                MediaType media)
    {
        auto &mediaCount = byMedia[PlacementIndex(media)];
        if (mediaCount == 0U) {
            return;
        }
        --mediaCount;
        if (total != 0U) {
            --total;
        }
    }

    void IncrementParentChild(Shard &parentShard, const Key &parentKey, MediaType childMedia)
    {
        const auto parent = parentShard.nodes.find(parentKey);
        if (parent != parentShard.nodes.end()) {
            IncrementCounts(parent->second.totalChildCount, parent->second.childCountByMedia, childMedia);
            RefreshCandidate(parentShard, parent->first, parent->second);
            return;
        }
        auto &detached = parentShard.detachedChildren[parentKey];
        IncrementCounts(detached.total, detached.byMedia, childMedia);
    }

    void DecrementParentChild(Shard &parentShard, const Key &parentKey, MediaType childMedia)
    {
        const auto parent = parentShard.nodes.find(parentKey);
        if (parent != parentShard.nodes.end()) {
            DecrementCounts(parent->second.totalChildCount, parent->second.childCountByMedia, childMedia);
            RefreshCandidate(parentShard, parent->first, parent->second);
            return;
        }
        const auto detached = parentShard.detachedChildren.find(parentKey);
        if (detached == parentShard.detachedChildren.end()) {
            return;
        }
        DecrementCounts(detached->second.total, detached->second.byMedia, childMedia);
        if (detached->second.Empty()) {
            parentShard.detachedChildren.erase(detached);
        }
    }

    void MoveParentChild(Shard &parentShard, const Key &parentKey, MediaType oldMedia, MediaType newMedia)
    {
        if (oldMedia == newMedia) {
            return;
        }
        const auto parent = parentShard.nodes.find(parentKey);
        if (parent != parentShard.nodes.end()) {
            DecrementCounts(parent->second.totalChildCount, parent->second.childCountByMedia, oldMedia);
            IncrementCounts(parent->second.totalChildCount, parent->second.childCountByMedia, newMedia);
            RefreshCandidate(parentShard, parent->first, parent->second);
            return;
        }
        auto &detached = parentShard.detachedChildren[parentKey];
        DecrementCounts(detached.total, detached.byMedia, oldMedia);
        IncrementCounts(detached.total, detached.byMedia, newMedia);
    }

    void PreserveDetachedChildren(Shard &shard, const Key &key, const TreeNode &node)
    {
        if (node.totalChildCount == 0U) {
            return;
        }
        auto &detached = shard.detachedChildren[key];
        detached.total += node.totalChildCount;
        for (size_t index = 0; index < kTreePlacementCount; ++index) {
            detached.byMedia[index] += node.childCountByMedia[index];
        }
    }

    Result EraseInternal(const Key &key, const Value *expected, std::function<bool(const Value &)> predicate,
                         Value *removedValue)
    {
        CompactHeapIfRequested();
        while (true) {
            Key parentKey;
            uint64_t generation = 0;
            {
                Shard &keyShard = ShardOf(key);
                MmcReadGuard guard(keyShard.lock);
                const auto node = keyShard.nodes.find(key);
                if (node == keyShard.nodes.end()) {
                    return MMC_UNMATCHED_KEY;
                }
                parentKey = node->second.parentKey;
                generation = node->second.generation;
            }

            const size_t keyShardIndex = ShardIndex(key);
            const size_t parentShardIndex = parentKey.empty() ? keyShardIndex : ShardIndex(parentKey);
            Shard &keyShard = *shards_[keyShardIndex];
            Shard &parentShard = *shards_[parentShardIndex];
            ScopedShardPairWriteLock guard(keyShard, keyShardIndex, parentShard, parentShardIndex);
            const auto node = keyShard.nodes.find(key);
            if (node == keyShard.nodes.end()) {
                return MMC_UNMATCHED_KEY;
            }
            if (node->second.generation != generation || node->second.parentKey != parentKey) {
                continue;
            }
            if (expected != nullptr && !(node->second.value == *expected)) {
                return MMC_UNMATCHED_KEY;
            }
            if (predicate && !predicate(node->second.value)) {
                return MMC_ERROR;
            }
            if (removedValue != nullptr) {
                *removedValue = node->second.value;
            }

            PreserveDetachedChildren(keyShard, key, node->second);
            if (!parentKey.empty()) {
                DecrementParentChild(parentShard, parentKey, node->second.currentMedia);
            }
            --keyShard.mediaCounts[PlacementIndex(node->second.currentMedia)];
            keyShard.nodes.erase(node);
            nodeCount_.fetch_sub(1U, std::memory_order_relaxed);
            return MMC_OK;
        }
    }

    Result DemoteInternal(const Key &key, const Value *expected)
    {
        CompactHeapIfRequested();
        Shard &shard = ShardOf(key);
        MmcWriteGuard guard(shard.lock);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end()) {
            return MMC_UNMATCHED_KEY;
        }
        if (expected != nullptr && !(node->second.value == *expected)) {
            return MMC_UNMATCHED_KEY;
        }
        node->second.priorityEviction = true;
        InvalidateCandidate(node->second);
        RefreshCandidate(shard, node->first, node->second);
        return MMC_OK;
    }

    Result UpdateMediaInternal(const Key &key, const Value *expected, MediaType newMedia, MediaType requiredOldMedia,
                               bool requireOldMedia)
    {
        CompactHeapIfRequested();
        if (!IsPlacementMedia(newMedia)) {
            return MMC_INVALID_PARAM;
        }
        while (true) {
            Key parentKey;
            uint64_t generation = 0;
            {
                Shard &keyShard = ShardOf(key);
                MmcReadGuard guard(keyShard.lock);
                const auto node = keyShard.nodes.find(key);
                if (node == keyShard.nodes.end()) {
                    return MMC_UNMATCHED_KEY;
                }
                parentKey = node->second.parentKey;
                generation = node->second.generation;
            }

            const size_t keyShardIndex = ShardIndex(key);
            const size_t parentShardIndex = parentKey.empty() ? keyShardIndex : ShardIndex(parentKey);
            Shard &keyShard = *shards_[keyShardIndex];
            Shard &parentShard = *shards_[parentShardIndex];
            ScopedShardPairWriteLock guard(keyShard, keyShardIndex, parentShard, parentShardIndex);
            const auto node = keyShard.nodes.find(key);
            if (node == keyShard.nodes.end()) {
                return MMC_UNMATCHED_KEY;
            }
            if (node->second.generation != generation || node->second.parentKey != parentKey) {
                continue;
            }
            if (expected != nullptr && !(node->second.value == *expected)) {
                return MMC_UNMATCHED_KEY;
            }
            if (requireOldMedia && node->second.currentMedia != requiredOldMedia) {
                return MMC_OK;
            }

            const MediaType oldMedia = node->second.currentMedia;
            InvalidateCandidate(node->second);
            // Invalidate a candidate already popped into the short prepare/commit window, including same-medium
            // reinsertion after rewarm.
            ++node->second.queueVersion;
            node->second.priorityEviction = false;
            if (oldMedia != newMedia) {
                --keyShard.mediaCounts[PlacementIndex(oldMedia)];
                ++keyShard.mediaCounts[PlacementIndex(newMedia)];
                node->second.currentMedia = newMedia;
                if (!parentKey.empty()) {
                    MoveParentChild(parentShard, parentKey, oldMedia, newMedia);
                }
            }
            RefreshCandidate(keyShard, node->first, node->second);
            return MMC_OK;
        }
    }

    bool PrepareNextCandidate(MediaType media, PreparedCandidate &prepared)
    {
        CompactHeapIfRequested();
        const size_t inspectCount = GetHeapSize(media);
        for (size_t inspected = 0; inspected < inspectCount; ++inspected) {
            Candidate candidate;
            if (!PopHeapCandidate(media, candidate)) {
                break;
            }
            Shard &shard = ShardOf(candidate.key);
            MmcWriteGuard guard(shard.lock);
            const auto node = shard.nodes.find(candidate.key);
            if (!IsCurrentCandidate(shard, node, candidate, media)) {
                continue;
            }
            node->second.candidateQueued = false;
            node->second.queuedMedia = MEDIA_NONE;
            node->second.candidateSequence = 0U;
            node->second.candidatePriority = false;
            node->second.evictionInProgress = true;
            ++node->second.queueVersion;
            prepared = {candidate.key, node->second.parentKey, media, node->second.generation,
                        node->second.queueVersion};
            return true;
        }
        return false;
    }

    bool PrepareSpecificCandidate(const Key &key, MediaType media, PreparedCandidate &prepared)
    {
        CompactHeapIfRequested();
        Shard &shard = ShardOf(key);
        MmcWriteGuard guard(shard.lock);
        const auto node = shard.nodes.find(key);
        if (node == shard.nodes.end() || node->second.currentMedia != media || !IsEligible(node->second)) {
            return false;
        }
        InvalidateCandidate(node->second);
        node->second.evictionInProgress = true;
        ++node->second.queueVersion;
        prepared = {key, node->second.parentKey, media, node->second.generation, node->second.queueVersion};
        return true;
    }

    bool EvictPreparedCandidate(
        const PreparedCandidate &prepared,
        const std::function<EvictResult(const Key &, const Value &, MediaType)> &moveFunc)
    {
        const size_t keyShardIndex = ShardIndex(prepared.key);
        const size_t parentShardIndex = prepared.parentKey.empty() ? keyShardIndex : ShardIndex(prepared.parentKey);
        Shard &keyShard = *shards_[keyShardIndex];
        Shard &parentShard = *shards_[parentShardIndex];
        ScopedShardPairWriteLock guard(keyShard, keyShardIndex, parentShard, parentShardIndex);
        const auto node = keyShard.nodes.find(prepared.key);
        if (node == keyShard.nodes.end()) {
            return false;
        }
        if (node->second.generation != prepared.generation || node->second.queueVersion != prepared.queueVersion ||
            !node->second.evictionInProgress || node->second.parentKey != prepared.parentKey ||
            node->second.currentMedia != prepared.media ||
            node->second.childCountByMedia[PlacementIndex(prepared.media)] != 0U || !node->second.ready) {
            if (node->second.generation == prepared.generation && node->second.evictionInProgress) {
                node->second.evictionInProgress = false;
                RefreshCandidate(keyShard, node->first, node->second);
            }
            return false;
        }

        const EvictResult result = moveFunc(prepared.key, node->second.value, prepared.media);
        if (result == EvictResult::FAIL) {
            node->second.evictionInProgress = false;
            // A leased or otherwise blocked key must not monopolize the top of the heap.
            RefreshCandidate(keyShard, node->first, node->second, true);
            return false;
        }

        if (result == EvictResult::MOVE_DOWN) {
            --keyShard.mediaCounts[PlacementIndex(prepared.media)];
            ++keyShard.mediaCounts[PlacementIndex(MEDIA_NONE)];
            node->second.currentMedia = MEDIA_NONE;
            node->second.priorityEviction = false;
            node->second.evictionInProgress = false;
            if (!prepared.parentKey.empty()) {
                MoveParentChild(parentShard, prepared.parentKey, prepared.media, MEDIA_NONE);
            }
            RefreshCandidate(keyShard, node->first, node->second);
            return true;
        }

        PreserveDetachedChildren(keyShard, prepared.key, node->second);
        if (!prepared.parentKey.empty()) {
            DecrementParentChild(parentShard, prepared.parentKey, prepared.media);
        }
        --keyShard.mediaCounts[PlacementIndex(prepared.media)];
        keyShard.nodes.erase(node);
        nodeCount_.fetch_sub(1U, std::memory_order_relaxed);
        return true;
    }

    bool IsCurrentCandidate(Shard &shard, typename std::unordered_map<Key, TreeNode>::iterator node,
                            const Candidate &candidate, MediaType media)
    {
        if (node == shard.nodes.end()) {
            return false;
        }
        return node->second.generation == candidate.generation &&
               node->second.queueVersion == candidate.queueVersion && node->second.candidateQueued &&
               node->second.candidateSequence == candidate.sequence &&
               node->second.candidatePriority == candidate.priority && node->second.queuedMedia == media &&
               node->second.currentMedia == media && IsEligible(node->second);
    }

    void SnapshotEntries(std::vector<std::pair<Key, Value>> &entries)
    {
        for (const auto &shardPtr : shards_) {
            MmcReadGuard guard(shardPtr->lock);
            entries.reserve(entries.size() + shardPtr->nodes.size());
            for (const auto &entry : shardPtr->nodes) {
                entries.emplace_back(entry.first, entry.second.value);
            }
        }
    }

    MediaType GetValueMedia(const Value &value) const
    {
        return getTypeFunc_ ? getTypeFunc_(value) : MEDIA_NONE;
    }

    uint64_t NextGeneration()
    {
        return nextGeneration_.fetch_add(1, std::memory_order_relaxed);
    }

    uint64_t NextCandidateSequence()
    {
        return nextCandidateSequence_.fetch_add(1, std::memory_order_relaxed);
    }

    size_t ShardIndex(const Key &key) const
    {
        return std::hash<Key>{}(key) % shards_.size();
    }

    Shard &ShardOf(const Key &key)
    {
        return *shards_[ShardIndex(key)];
    }

    static void MaybeYield(size_t attempted, uint32_t yieldInterval, uint32_t yieldDurationUs)
    {
        if (yieldInterval != 0U && yieldDurationUs != 0U && attempted % yieldInterval == 0U) {
            std::this_thread::sleep_for(std::chrono::microseconds(yieldDurationUs));
        }
    }

    std::function<MediaType(const Value &)> getTypeFunc_;
    std::vector<std::unique_ptr<Shard>> shards_;
    std::mutex heapMutex_;
    std::mutex heapCompactionMutex_;
    std::array<CandidateHeap, kTreeHeapCount> leafHeaps_;
    std::atomic<size_t> nodeCount_{0U};
    std::atomic<bool> heapCompactionRequested_{false};
    std::atomic<uint64_t> nextCandidateSequence_{1U};
    std::atomic<uint64_t> nextGeneration_{1};
};

} // namespace mmc
} // namespace ock

#endif // MF_HYBRID_MMC_META_CONTAINER_TREE_H
