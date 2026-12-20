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

#include "mmc_meta_metric_manager.h"

#include <cstring>

#include "mmc_logger.h"

namespace prometheus {
namespace simpleapi {
auto registry_ptr = std::make_shared<Registry>();
Registry &registry = *registry_ptr;
} // namespace simpleapi
} // namespace prometheus

namespace ock {
namespace mmc {

bool MmcMetaMetricManager::IsPerRankEnabled()
{
    static const bool enabled = []() {
        const char *env = std::getenv("MMC_ENABLE_PER_RANK_METRICS");
        bool on = env != nullptr && (std::strcmp(env, "1") == 0 || std::strcmp(env, "true") == 0 ||
                                     std::strcmp(env, "ON") == 0 || std::strcmp(env, "on") == 0);
        MMC_LOG_INFO("MMC_ENABLE_PER_RANK_METRICS=" << (env != nullptr ? env : "(unset)") << ", enabled=" << on);
        return on;
    }();
    return enabled;
}

MmcMetaMetricManager::MmcMetaMetricManager()
    : allocRequestCounter_("memcache_alloc_requests_total", "Total number of Alloc requests"),
      allocSuccessCounter_("memcache_alloc_successes_total", "Total number of Alloc successes"),
      allocFailureCounter_("memcache_alloc_failures_total", "Total number of Alloc failures"),
      batchAllocRequestCounter_("memcache_batch_alloc_requests_total", "Total number of BatchAlloc requests"),
      batchAllocSuccessCounter_("memcache_batch_alloc_successes_total", "Total number of BatchAlloc successes"),
      batchAllocFailureCounter_("memcache_batch_alloc_failures_total", "Total number of BatchAlloc failures"),
      getRequestCounter_("memcache_get_requests_total", "Total number of Get requests"),
      getSuccessCounter_("memcache_get_successes_total", "Total number of Get successes"),
      getFailureCounter_("memcache_get_failures_total", "Total number of Get failures"),
      getNotFoundCounter_("memcache_get_not_found_total", "Total number of Get not found results"),
      batchGetRequestCounter_("memcache_batch_get_requests_total", "Total number of BatchGet requests"),
      batchGetSuccessCounter_("memcache_batch_get_successes_total", "Total number of BatchGet successes"),
      batchGetFailureCounter_("memcache_batch_get_failures_total", "Total number of BatchGet failures"),
      batchGetNotFoundCounter_("memcache_batch_get_not_found_total", "Total number of BatchGet not found results"),
      removeRequestCounter_("memcache_remove_requests_total", "Total number of Remove requests"),
      removeSuccessCounter_("memcache_remove_successes_total", "Total number of Remove successes"),
      removeFailureCounter_("memcache_remove_failures_total", "Total number of Remove failures"),
      removeNotFoundCounter_("memcache_remove_not_found_total", "Total number of Remove not found results"),
      batchRemoveRequestCounter_("memcache_batch_remove_requests_total", "Total number of BatchRemove requests"),
      batchRemoveSuccessCounter_("memcache_batch_remove_successes_total", "Total number of BatchRemove successes"),
      batchRemoveFailureCounter_("memcache_batch_remove_failures_total", "Total number of BatchRemove failures"),
      batchRemoveNotFoundCounter_("memcache_batch_remove_not_found_total",
                                  "Total number of BatchRemove not found results"),
      removeAllRequestCounter_("memcache_remove_all_requests_total", "Total number of RemoveAll requests"),
      removeAllSuccessCounter_("memcache_remove_all_successes_total", "Total number of RemoveAll successes"),
      removeAllFailureCounter_("memcache_remove_all_failures_total", "Total number of RemoveAll failures"),
      updateStateRequestCounter_("memcache_update_state_requests_total", "Total number of UpdateState requests"),
      updateStateSuccessCounter_("memcache_update_state_successes_total", "Total number of UpdateState successes"),
      updateStateFailureCounter_("memcache_update_state_failures_total", "Total number of UpdateState failures"),
      updateStateNotFoundCounter_("memcache_update_state_not_found_total",
                                  "Total number of UpdateState not found results"),
      batchUpdateStateRequestCounter_("memcache_batch_update_state_requests_total",
                                      "Total number of BatchUpdateState requests"),
      batchUpdateStateSuccessCounter_("memcache_batch_update_state_successes_total",
                                      "Total number of BatchUpdateState successes"),
      batchUpdateStateFailureCounter_("memcache_batch_update_state_failures_total",
                                      "Total number of BatchUpdateState failures"),
      batchUpdateStateNotFoundCounter_("memcache_batch_update_state_not_found_total",
                                       "Total number of BatchUpdateState not found results"),
      queryRequestCounter_("memcache_query_requests_total", "Total number of Query requests"),
      querySuccessCounter_("memcache_query_successes_total", "Total number of Query successes"),
      queryFailureCounter_("memcache_query_failures_total", "Total number of Query failures"),
      queryNotFoundCounter_("memcache_query_not_found_total", "Total number of Query not found results"),
      batchQueryRequestCounter_("memcache_batch_query_requests_total", "Total number of BatchQuery requests"),
      batchQuerySuccessCounter_("memcache_batch_query_successes_total", "Total number of BatchQuery successes"),
      batchQueryFailureCounter_("memcache_batch_query_failures_total", "Total number of BatchQuery failures"),
      batchQueryNotFoundCounter_("memcache_batch_query_not_found_total",
                                 "Total number of BatchQuery not found results"),
      getAllKeysRequestCounter_("memcache_get_all_keys_requests_total", "Total number of GetAllKeys requests"),
      getAllKeysSuccessCounter_("memcache_get_all_keys_successes_total", "Total number of GetAllKeys successes"),
      getAllKeysFailureCounter_("memcache_get_all_keys_failures_total", "Total number of GetAllKeys failures"),
      existKeyRequestCounter_("memcache_exist_key_requests_total", "Total number of ExistKey requests"),
      existKeySuccessCounter_("memcache_exist_key_successes_total", "Total number of ExistKey successes"),
      existKeyFailureCounter_("memcache_exist_key_failures_total", "Total number of ExistKey failures"),
      existKeyNotFoundCounter_("memcache_exist_key_not_found_total", "Total number of ExistKey not found results"),
      batchExistKeyRequestCounter_("memcache_batch_exist_key_requests_total", "Total number of BatchExistKey requests"),
      batchExistKeySuccessCounter_("memcache_batch_exist_key_successes_total",
                                   "Total number of BatchExistKey successes"),
      batchExistKeyFailureCounter_("memcache_batch_exist_key_failures_total", "Total number of BatchExistKey failures"),
      batchExistKeyNotFoundCounter_("memcache_batch_exist_key_not_found_total",
                                    "Total number of BatchExistKey not found results"),
      mountRequestCounter_("memcache_mount_requests_total", "Total number of Mount requests"),
      mountSuccessCounter_("memcache_mount_successes_total", "Total number of Mount successes"),
      mountFailureCounter_("memcache_mount_failures_total", "Total number of Mount failures"),
      unmountRequestCounter_("memcache_unmount_requests_total", "Total number of Unmount requests"),
      unmountSuccessCounter_("memcache_unmount_successes_total", "Total number of Unmount successes"),
      unmountFailureCounter_("memcache_unmount_failures_total", "Total number of Unmount failures"),
      evictCounter_("memcache_evict_operations_total", "Total number of eviction operations"),
      leaseWaitTimeoutCounter_("memcache_lease_wait_timeouts_total",
                               "Total number of removals that waited until a lease timed out"),
      rewarmCounter_("memcache_rewarm_total", "Total number of SSD->DRAM rewarm operations"),
      rewarmFailCounter_("memcache_rewarm_failed_total", "Total number of failed SSD->DRAM rewarm operations"),
      getHitDramCounter_("memcache_get_hits_dram_total", "Total number of Get hits served from DRAM"),
      getHitSsdCounter_("memcache_get_hits_ssd_total", "Total number of Get hits served from SSD (rewarm)"),
      queryHitKeysCounter_("memcache_query_hit_keys_total", "Total number of keys hit by Query and BatchQuery"),
      rewarmBytesCounter_("memcache_rewarm_bytes_total", "Total bytes rewarmed from SSD to DRAM"),
      rewarmBytesCurrentGauge_("memcache_rewarm_bytes_current", "Current bytes occupied by rewarmed data"),
      keyCountGauge_("memcache_stored_keys", "Current number of stored keys"),
      prefixTreeNodeGauge_("memcache_prefix_tree_nodes", "Current number of prefix-tree nodes"),
      prefixTreeOrphanGauge_("memcache_prefix_tree_orphans", "Current number of prefix-tree orphan nodes"),
      prefixTreeParentConflictGauge_("memcache_prefix_tree_parent_conflicts", "Observed prefix-tree parent conflicts"),
      prefixTreeStaleHeapPopGauge_("memcache_prefix_tree_stale_heap_pops", "Discarded stale prefix-tree heap entries"),
      prefixTreeLeafCandidateGauge_("memcache_prefix_tree_leaf_candidates", "Returned prefix-tree leaf candidates"),
      prefixEvictionAttemptCounter_("memcache_prefix_eviction_attempts_total", "Prefix eviction candidate attempts"),
      prefixEvictionSuccessCounter_("memcache_prefix_eviction_success_total", "Successful prefix-selected evictions"),
      prefixEvictionLruFallbackCounter_("memcache_prefix_eviction_lru_fallback_total",
                                        "Eviction slots completed through the ordinary LRU/FIFO policy"),
      asyncFlushBlobAddedCounter_("memcache_flush_blobs_total", "Total number of SSD blobs registered via async flush"),
      asyncFlushBlobBytesCounter_("memcache_flush_bytes_total", "Total bytes flushed to SSD via async flush"),
      localFirstFallbackCounter_("memcache_local_first_fallback_total",
                                 "ALLOC_LOCAL_FIRST target backendId alloc failures falling back to random")
// per-rank counters (pure data, metric names passed at serialization time)
{}

MmcMetaMetricSnapshot MmcMetaMetricManager::GetSnapshot() const
{
    MmcMetaMetricSnapshot snapshot;
    snapshot.allocRequestCount = static_cast<uint64_t>(allocRequestCounter_.value());
    snapshot.allocSuccessCount = static_cast<uint64_t>(allocSuccessCounter_.value());
    snapshot.allocFailureCount = static_cast<uint64_t>(allocFailureCounter_.value());
    snapshot.batchAllocRequestCount = static_cast<uint64_t>(batchAllocRequestCounter_.value());
    snapshot.batchAllocSuccessCount = static_cast<uint64_t>(batchAllocSuccessCounter_.value());
    snapshot.batchAllocFailureCount = static_cast<uint64_t>(batchAllocFailureCounter_.value());
    snapshot.getRequestCount = static_cast<uint64_t>(getRequestCounter_.value());
    snapshot.getSuccessCount = static_cast<uint64_t>(getSuccessCounter_.value());
    snapshot.getFailureCount = static_cast<uint64_t>(getFailureCounter_.value());
    snapshot.getNotFoundCount = static_cast<uint64_t>(getNotFoundCounter_.value());
    snapshot.batchGetRequestCount = static_cast<uint64_t>(batchGetRequestCounter_.value());
    snapshot.batchGetSuccessCount = static_cast<uint64_t>(batchGetSuccessCounter_.value());
    snapshot.batchGetFailureCount = static_cast<uint64_t>(batchGetFailureCounter_.value());
    snapshot.batchGetNotFoundCount = static_cast<uint64_t>(batchGetNotFoundCounter_.value());
    snapshot.removeRequestCount = static_cast<uint64_t>(removeRequestCounter_.value());
    snapshot.removeSuccessCount = static_cast<uint64_t>(removeSuccessCounter_.value());
    snapshot.removeFailureCount = static_cast<uint64_t>(removeFailureCounter_.value());
    snapshot.removeNotFoundCount = static_cast<uint64_t>(removeNotFoundCounter_.value());
    snapshot.batchRemoveRequestCount = static_cast<uint64_t>(batchRemoveRequestCounter_.value());
    snapshot.batchRemoveSuccessCount = static_cast<uint64_t>(batchRemoveSuccessCounter_.value());
    snapshot.batchRemoveFailureCount = static_cast<uint64_t>(batchRemoveFailureCounter_.value());
    snapshot.batchRemoveNotFoundCount = static_cast<uint64_t>(batchRemoveNotFoundCounter_.value());
    snapshot.removeAllRequestCount = static_cast<uint64_t>(removeAllRequestCounter_.value());
    snapshot.removeAllSuccessCount = static_cast<uint64_t>(removeAllSuccessCounter_.value());
    snapshot.removeAllFailureCount = static_cast<uint64_t>(removeAllFailureCounter_.value());
    snapshot.updateStateRequestCount = static_cast<uint64_t>(updateStateRequestCounter_.value());
    snapshot.updateStateSuccessCount = static_cast<uint64_t>(updateStateSuccessCounter_.value());
    snapshot.updateStateFailureCount = static_cast<uint64_t>(updateStateFailureCounter_.value());
    snapshot.updateStateNotFoundCount = static_cast<uint64_t>(updateStateNotFoundCounter_.value());
    snapshot.batchUpdateStateRequestCount = static_cast<uint64_t>(batchUpdateStateRequestCounter_.value());
    snapshot.batchUpdateStateSuccessCount = static_cast<uint64_t>(batchUpdateStateSuccessCounter_.value());
    snapshot.batchUpdateStateFailureCount = static_cast<uint64_t>(batchUpdateStateFailureCounter_.value());
    snapshot.batchUpdateStateNotFoundCount = static_cast<uint64_t>(batchUpdateStateNotFoundCounter_.value());
    snapshot.queryRequestCount = static_cast<uint64_t>(queryRequestCounter_.value());
    snapshot.querySuccessCount = static_cast<uint64_t>(querySuccessCounter_.value());
    snapshot.queryFailureCount = static_cast<uint64_t>(queryFailureCounter_.value());
    snapshot.queryNotFoundCount = static_cast<uint64_t>(queryNotFoundCounter_.value());
    snapshot.batchQueryRequestCount = static_cast<uint64_t>(batchQueryRequestCounter_.value());
    snapshot.batchQuerySuccessCount = static_cast<uint64_t>(batchQuerySuccessCounter_.value());
    snapshot.batchQueryFailureCount = static_cast<uint64_t>(batchQueryFailureCounter_.value());
    snapshot.batchQueryNotFoundCount = static_cast<uint64_t>(batchQueryNotFoundCounter_.value());
    snapshot.getAllKeysRequestCount = static_cast<uint64_t>(getAllKeysRequestCounter_.value());
    snapshot.getAllKeysSuccessCount = static_cast<uint64_t>(getAllKeysSuccessCounter_.value());
    snapshot.getAllKeysFailureCount = static_cast<uint64_t>(getAllKeysFailureCounter_.value());
    snapshot.existKeyRequestCount = static_cast<uint64_t>(existKeyRequestCounter_.value());
    snapshot.existKeySuccessCount = static_cast<uint64_t>(existKeySuccessCounter_.value());
    snapshot.existKeyFailureCount = static_cast<uint64_t>(existKeyFailureCounter_.value());
    snapshot.existKeyNotFoundCount = static_cast<uint64_t>(existKeyNotFoundCounter_.value());
    snapshot.batchExistKeyRequestCount = static_cast<uint64_t>(batchExistKeyRequestCounter_.value());
    snapshot.batchExistKeySuccessCount = static_cast<uint64_t>(batchExistKeySuccessCounter_.value());
    snapshot.batchExistKeyFailureCount = static_cast<uint64_t>(batchExistKeyFailureCounter_.value());
    snapshot.batchExistKeyNotFoundCount = static_cast<uint64_t>(batchExistKeyNotFoundCounter_.value());
    snapshot.mountRequestCount = static_cast<uint64_t>(mountRequestCounter_.value());
    snapshot.mountSuccessCount = static_cast<uint64_t>(mountSuccessCounter_.value());
    snapshot.mountFailureCount = static_cast<uint64_t>(mountFailureCounter_.value());
    snapshot.unmountRequestCount = static_cast<uint64_t>(unmountRequestCounter_.value());
    snapshot.unmountSuccessCount = static_cast<uint64_t>(unmountSuccessCounter_.value());
    snapshot.unmountFailureCount = static_cast<uint64_t>(unmountFailureCounter_.value());
    snapshot.evictCount = static_cast<uint64_t>(evictCounter_.value());
    snapshot.leaseWaitTimeoutCount = static_cast<uint64_t>(leaseWaitTimeoutCounter_.value());
    snapshot.rewarmCount = static_cast<uint64_t>(rewarmCounter_.value());
    snapshot.rewarmFailCount = static_cast<uint64_t>(rewarmFailCounter_.value());
    snapshot.getHitDramCount = static_cast<uint64_t>(getHitDramCounter_.value());
    snapshot.queryHitKeysCount = static_cast<uint64_t>(queryHitKeysCounter_.value());
    snapshot.getHitSsdCount = static_cast<uint64_t>(getHitSsdCounter_.value());
    snapshot.rewarmBytesCount = static_cast<uint64_t>(rewarmBytesCounter_.value());
    snapshot.rewarmBytesCurrent = static_cast<uint64_t>(rewarmBytesCurrentGauge_.value());
    snapshot.keyCount = static_cast<uint64_t>(keyCountGauge_.value());
    snapshot.asyncFlushBlobAdded = static_cast<uint64_t>(asyncFlushBlobAddedCounter_.value());
    snapshot.asyncFlushBlobBytes = static_cast<uint64_t>(asyncFlushBlobBytesCounter_.value());
    snapshot.localFirstFallbackCount = static_cast<uint64_t>(localFirstFallbackCounter_.value());
    snapshot.prefixTreeNodeCount = static_cast<uint64_t>(prefixTreeNodeGauge_.value());
    snapshot.prefixTreeOrphanCount = static_cast<uint64_t>(prefixTreeOrphanGauge_.value());
    snapshot.prefixTreeParentConflictCount = static_cast<uint64_t>(prefixTreeParentConflictGauge_.value());
    snapshot.prefixTreeStaleHeapPopCount = static_cast<uint64_t>(prefixTreeStaleHeapPopGauge_.value());
    snapshot.prefixTreeLeafCandidateCount = static_cast<uint64_t>(prefixTreeLeafCandidateGauge_.value());
    snapshot.prefixEvictionAttemptCount = static_cast<uint64_t>(prefixEvictionAttemptCounter_.value());
    snapshot.prefixEvictionSuccessCount = static_cast<uint64_t>(prefixEvictionSuccessCounter_.value());
    snapshot.prefixEvictionLruFallbackCount = static_cast<uint64_t>(prefixEvictionLruFallbackCounter_.value());

    // per-rank internal counters
    if (IsPerRankEnabled()) {
        snapshot.evictCountByRank = evictRankedCounter_.GetRankMap();
        snapshot.getHitDramCountByRank = getHitDramRankedCounter_.GetRankMap();
        snapshot.getHitSsdCountByRank = getHitSsdRankedCounter_.GetRankMap();
        snapshot.rewarmCountByRank = rewarmRankedCounter_.GetRankMap();
        snapshot.rewarmFailCountByRank = rewarmFailRankedCounter_.GetRankMap();
        snapshot.rewarmBytesByRank = rewarmBytesRankedCounter_.GetRankMap();
        snapshot.rewarmBytesCurrentByRank = rewarmBytesCurrentRankedCounter_.GetRankMap();
        snapshot.asyncFlushBlobAddedByRank = asyncFlushBlobAddedRankedCounter_.GetRankMap();
        snapshot.asyncFlushBlobBytesByRank = asyncFlushBlobBytesRankedCounter_.GetRankMap();
    }

    return snapshot;
}

void MmcMetaMetricManager::AppendRestApiPerRankMetrics(std::ostringstream &oss) const
{
    rankedAlloc_.AppendPerRankToStream(oss, "memcache_alloc_requests_total", "memcache_alloc_successes_total",
                                       "memcache_alloc_failures_total", "");
    rankedBatchAlloc_.AppendPerRankToStream(oss, "memcache_batch_alloc_requests_total",
                                            "memcache_batch_alloc_successes_total",
                                            "memcache_batch_alloc_failures_total", "");
    rankedGet_.AppendPerRankToStream(oss, "memcache_get_requests_total", "memcache_get_successes_total",
                                     "memcache_get_failures_total", "memcache_get_not_found_total");
    rankedBatchGet_.AppendPerRankToStream(oss, "memcache_batch_get_requests_total",
                                          "memcache_batch_get_successes_total", "memcache_batch_get_failures_total",
                                          "memcache_batch_get_not_found_total");
    rankedRemove_.AppendPerRankToStream(oss, "memcache_remove_requests_total", "memcache_remove_successes_total",
                                        "memcache_remove_failures_total", "memcache_remove_not_found_total");
    rankedBatchRemove_.AppendPerRankToStream(
        oss, "memcache_batch_remove_requests_total", "memcache_batch_remove_successes_total",
        "memcache_batch_remove_failures_total", "memcache_batch_remove_not_found_total");
    rankedRemoveAll_.AppendPerRankToStream(oss, "memcache_remove_all_requests_total",
                                           "memcache_remove_all_successes_total", "memcache_remove_all_failures_total",
                                           "");
    rankedUpdateState_.AppendPerRankToStream(
        oss, "memcache_update_state_requests_total", "memcache_update_state_successes_total",
        "memcache_update_state_failures_total", "memcache_update_state_not_found_total");
    rankedBatchUpdateState_.AppendPerRankToStream(
        oss, "memcache_batch_update_state_requests_total", "memcache_batch_update_state_successes_total",
        "memcache_batch_update_state_failures_total", "memcache_batch_update_state_not_found_total");
    rankedQuery_.AppendPerRankToStream(oss, "memcache_query_requests_total", "memcache_query_successes_total",
                                       "memcache_query_failures_total", "memcache_query_not_found_total");
    rankedBatchQuery_.AppendPerRankToStream(
        oss, "memcache_batch_query_requests_total", "memcache_batch_query_successes_total",
        "memcache_batch_query_failures_total", "memcache_batch_query_not_found_total");
    rankedGetAllKeys_.AppendPerRankToStream(oss, "memcache_get_all_keys_requests_total",
                                            "memcache_get_all_keys_successes_total",
                                            "memcache_get_all_keys_failures_total", "");
    rankedExistKey_.AppendPerRankToStream(oss, "memcache_exist_key_requests_total",
                                          "memcache_exist_key_successes_total", "memcache_exist_key_failures_total",
                                          "memcache_exist_key_not_found_total");
    rankedBatchExistKey_.AppendPerRankToStream(
        oss, "memcache_batch_exist_key_requests_total", "memcache_batch_exist_key_successes_total",
        "memcache_batch_exist_key_failures_total", "memcache_batch_exist_key_not_found_total");
    rankedMount_.AppendPerRankToStream(oss, "memcache_mount_requests_total", "memcache_mount_successes_total",
                                       "memcache_mount_failures_total", "");
    rankedUnmount_.AppendPerRankToStream(oss, "memcache_unmount_requests_total", "memcache_unmount_successes_total",
                                         "memcache_unmount_failures_total", "");
}

// global dispatching (unchanged)
void MmcMetaMetricManager::IncrementRequestCounter(RestMetricType type)
{
    switch (type) {
        case RestMetricType::ALLOC:
            allocRequestCounter_++;
            return;
        case RestMetricType::BATCH_ALLOC:
            batchAllocRequestCounter_++;
            return;
        case RestMetricType::GET:
            getRequestCounter_++;
            return;
        case RestMetricType::BATCH_GET:
            batchGetRequestCounter_++;
            return;
        case RestMetricType::REMOVE:
            removeRequestCounter_++;
            return;
        case RestMetricType::BATCH_REMOVE:
            batchRemoveRequestCounter_++;
            return;
        case RestMetricType::REMOVE_ALL:
            removeAllRequestCounter_++;
            return;
        case RestMetricType::UPDATE_STATE:
            updateStateRequestCounter_++;
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            batchUpdateStateRequestCounter_++;
            return;
        case RestMetricType::QUERY:
            queryRequestCounter_++;
            return;
        case RestMetricType::BATCH_QUERY:
            batchQueryRequestCounter_++;
            return;
        case RestMetricType::GET_ALL_KEYS:
            getAllKeysRequestCounter_++;
            return;
        case RestMetricType::EXIST_KEY:
            existKeyRequestCounter_++;
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            batchExistKeyRequestCounter_++;
            return;
        case RestMetricType::MOUNT:
            mountRequestCounter_++;
            return;
        case RestMetricType::UNMOUNT:
            unmountRequestCounter_++;
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementSuccessCounter(RestMetricType type)
{
    switch (type) {
        case RestMetricType::ALLOC:
            allocSuccessCounter_++;
            return;
        case RestMetricType::BATCH_ALLOC:
            batchAllocSuccessCounter_++;
            return;
        case RestMetricType::GET:
            getSuccessCounter_++;
            return;
        case RestMetricType::BATCH_GET:
            batchGetSuccessCounter_++;
            return;
        case RestMetricType::REMOVE:
            removeSuccessCounter_++;
            return;
        case RestMetricType::BATCH_REMOVE:
            batchRemoveSuccessCounter_++;
            return;
        case RestMetricType::REMOVE_ALL:
            removeAllSuccessCounter_++;
            return;
        case RestMetricType::UPDATE_STATE:
            updateStateSuccessCounter_++;
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            batchUpdateStateSuccessCounter_++;
            return;
        case RestMetricType::QUERY:
            querySuccessCounter_++;
            return;
        case RestMetricType::BATCH_QUERY:
            batchQuerySuccessCounter_++;
            return;
        case RestMetricType::GET_ALL_KEYS:
            getAllKeysSuccessCounter_++;
            return;
        case RestMetricType::EXIST_KEY:
            existKeySuccessCounter_++;
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            batchExistKeySuccessCounter_++;
            return;
        case RestMetricType::MOUNT:
            mountSuccessCounter_++;
            return;
        case RestMetricType::UNMOUNT:
            unmountSuccessCounter_++;
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementFailureCounter(RestMetricType type)
{
    switch (type) {
        case RestMetricType::ALLOC:
            allocFailureCounter_++;
            return;
        case RestMetricType::BATCH_ALLOC:
            batchAllocFailureCounter_++;
            return;
        case RestMetricType::GET:
            getFailureCounter_++;
            return;
        case RestMetricType::BATCH_GET:
            batchGetFailureCounter_++;
            return;
        case RestMetricType::REMOVE:
            removeFailureCounter_++;
            return;
        case RestMetricType::BATCH_REMOVE:
            batchRemoveFailureCounter_++;
            return;
        case RestMetricType::REMOVE_ALL:
            removeAllFailureCounter_++;
            return;
        case RestMetricType::UPDATE_STATE:
            updateStateFailureCounter_++;
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            batchUpdateStateFailureCounter_++;
            return;
        case RestMetricType::QUERY:
            queryFailureCounter_++;
            return;
        case RestMetricType::BATCH_QUERY:
            batchQueryFailureCounter_++;
            return;
        case RestMetricType::GET_ALL_KEYS:
            getAllKeysFailureCounter_++;
            return;
        case RestMetricType::EXIST_KEY:
            existKeyFailureCounter_++;
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            batchExistKeyFailureCounter_++;
            return;
        case RestMetricType::MOUNT:
            mountFailureCounter_++;
            return;
        case RestMetricType::UNMOUNT:
            unmountFailureCounter_++;
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementNotFoundCounter(RestMetricType type)
{
    switch (type) {
        case RestMetricType::GET:
            getNotFoundCounter_++;
            return;
        case RestMetricType::BATCH_GET:
            batchGetNotFoundCounter_++;
            return;
        case RestMetricType::REMOVE:
            removeNotFoundCounter_++;
            return;
        case RestMetricType::BATCH_REMOVE:
            batchRemoveNotFoundCounter_++;
            return;
        case RestMetricType::UPDATE_STATE:
            updateStateNotFoundCounter_++;
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            batchUpdateStateNotFoundCounter_++;
            return;
        case RestMetricType::QUERY:
            queryNotFoundCounter_++;
            return;
        case RestMetricType::BATCH_QUERY:
            batchQueryNotFoundCounter_++;
            return;
        case RestMetricType::EXIST_KEY:
            existKeyNotFoundCounter_++;
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            batchExistKeyNotFoundCounter_++;
            return;
        default:
            return;
    }
}

// per-rank dispatching
void MmcMetaMetricManager::IncrementRequestCounter(RestMetricType type, uint32_t rank)
{
    IncrementRequestCounter(type);
    if (!IsPerRankEnabled()) {
        return;
    }
    switch (type) {
        case RestMetricType::ALLOC:
            rankedAlloc_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_ALLOC:
            rankedBatchAlloc_.IncrementRequest(rank);
            return;
        case RestMetricType::GET:
            rankedGet_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_GET:
            rankedBatchGet_.IncrementRequest(rank);
            return;
        case RestMetricType::REMOVE:
            rankedRemove_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_REMOVE:
            rankedBatchRemove_.IncrementRequest(rank);
            return;
        case RestMetricType::REMOVE_ALL:
            rankedRemoveAll_.IncrementRequest(rank);
            return;
        case RestMetricType::UPDATE_STATE:
            rankedUpdateState_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            rankedBatchUpdateState_.IncrementRequest(rank);
            return;
        case RestMetricType::QUERY:
            rankedQuery_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_QUERY:
            rankedBatchQuery_.IncrementRequest(rank);
            return;
        case RestMetricType::GET_ALL_KEYS:
            rankedGetAllKeys_.IncrementRequest(rank);
            return;
        case RestMetricType::EXIST_KEY:
            rankedExistKey_.IncrementRequest(rank);
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            rankedBatchExistKey_.IncrementRequest(rank);
            return;
        case RestMetricType::MOUNT:
            rankedMount_.IncrementRequest(rank);
            return;
        case RestMetricType::UNMOUNT:
            rankedUnmount_.IncrementRequest(rank);
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementSuccessCounter(RestMetricType type, uint32_t rank)
{
    IncrementSuccessCounter(type);
    if (!IsPerRankEnabled()) {
        return;
    }
    switch (type) {
        case RestMetricType::ALLOC:
            rankedAlloc_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_ALLOC:
            rankedBatchAlloc_.IncrementSuccess(rank);
            return;
        case RestMetricType::GET:
            rankedGet_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_GET:
            rankedBatchGet_.IncrementSuccess(rank);
            return;
        case RestMetricType::REMOVE:
            rankedRemove_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_REMOVE:
            rankedBatchRemove_.IncrementSuccess(rank);
            return;
        case RestMetricType::REMOVE_ALL:
            rankedRemoveAll_.IncrementSuccess(rank);
            return;
        case RestMetricType::UPDATE_STATE:
            rankedUpdateState_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            rankedBatchUpdateState_.IncrementSuccess(rank);
            return;
        case RestMetricType::QUERY:
            rankedQuery_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_QUERY:
            rankedBatchQuery_.IncrementSuccess(rank);
            return;
        case RestMetricType::GET_ALL_KEYS:
            rankedGetAllKeys_.IncrementSuccess(rank);
            return;
        case RestMetricType::EXIST_KEY:
            rankedExistKey_.IncrementSuccess(rank);
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            rankedBatchExistKey_.IncrementSuccess(rank);
            return;
        case RestMetricType::MOUNT:
            rankedMount_.IncrementSuccess(rank);
            return;
        case RestMetricType::UNMOUNT:
            rankedUnmount_.IncrementSuccess(rank);
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementFailureCounter(RestMetricType type, uint32_t rank)
{
    IncrementFailureCounter(type);
    if (!IsPerRankEnabled()) {
        return;
    }
    switch (type) {
        case RestMetricType::ALLOC:
            rankedAlloc_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_ALLOC:
            rankedBatchAlloc_.IncrementFailure(rank);
            return;
        case RestMetricType::GET:
            rankedGet_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_GET:
            rankedBatchGet_.IncrementFailure(rank);
            return;
        case RestMetricType::REMOVE:
            rankedRemove_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_REMOVE:
            rankedBatchRemove_.IncrementFailure(rank);
            return;
        case RestMetricType::REMOVE_ALL:
            rankedRemoveAll_.IncrementFailure(rank);
            return;
        case RestMetricType::UPDATE_STATE:
            rankedUpdateState_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            rankedBatchUpdateState_.IncrementFailure(rank);
            return;
        case RestMetricType::QUERY:
            rankedQuery_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_QUERY:
            rankedBatchQuery_.IncrementFailure(rank);
            return;
        case RestMetricType::GET_ALL_KEYS:
            rankedGetAllKeys_.IncrementFailure(rank);
            return;
        case RestMetricType::EXIST_KEY:
            rankedExistKey_.IncrementFailure(rank);
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            rankedBatchExistKey_.IncrementFailure(rank);
            return;
        case RestMetricType::MOUNT:
            rankedMount_.IncrementFailure(rank);
            return;
        case RestMetricType::UNMOUNT:
            rankedUnmount_.IncrementFailure(rank);
            return;
        default:
            return;
    }
}

void MmcMetaMetricManager::IncrementNotFoundCounter(RestMetricType type, uint32_t rank)
{
    IncrementNotFoundCounter(type);
    if (!IsPerRankEnabled()) {
        return;
    }
    switch (type) {
        case RestMetricType::GET:
            rankedGet_.IncrementNotFound(rank);
            return;
        case RestMetricType::BATCH_GET:
            rankedBatchGet_.IncrementNotFound(rank);
            return;
        case RestMetricType::REMOVE:
            rankedRemove_.IncrementNotFound(rank);
            return;
        case RestMetricType::BATCH_REMOVE:
            rankedBatchRemove_.IncrementNotFound(rank);
            return;
        case RestMetricType::UPDATE_STATE:
            rankedUpdateState_.IncrementNotFound(rank);
            return;
        case RestMetricType::BATCH_UPDATE_STATE:
            rankedBatchUpdateState_.IncrementNotFound(rank);
            return;
        case RestMetricType::QUERY:
            rankedQuery_.IncrementNotFound(rank);
            return;
        case RestMetricType::BATCH_QUERY:
            rankedBatchQuery_.IncrementNotFound(rank);
            return;
        case RestMetricType::EXIST_KEY:
            rankedExistKey_.IncrementNotFound(rank);
            return;
        case RestMetricType::BATCH_EXIST_KEY:
            rankedBatchExistKey_.IncrementNotFound(rank);
            return;
        default:
            return;
    }
}

} // namespace mmc
} // namespace ock
