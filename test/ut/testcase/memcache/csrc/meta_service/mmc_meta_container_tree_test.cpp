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

#include <gtest/gtest.h>

#include "mmc_meta_container_tree.cpp"

namespace ock {
namespace mmc {
namespace {

struct TreeTestValue {
    uint32_t id{0};
    MediaType media{MEDIA_NONE};

    bool operator==(const TreeTestValue &other) const
    {
        return id == other.id && media == other.media;
    }
};

using TreeContainer = MmcMetaContainerTree<std::string, TreeTestValue>;
constexpr uint16_t kTestHighWatermark = 90U;
constexpr uint16_t kTestLowWatermark = 0U;

std::unique_ptr<TreeContainer> MakeTree(uint32_t shardCount = 1U)
{
    return std::make_unique<TreeContainer>([](const TreeTestValue &value) { return value.media; }, shardCount);
}

std::string FindKeyForShard(size_t shardIndex, size_t shardCount)
{
    constexpr size_t kMaxShardKeySearch = 4096U;
    for (size_t suffix = 0; suffix < kMaxShardKeySearch; ++suffix) {
        const std::string key = "shard_key_" + std::to_string(suffix);
        if (std::hash<std::string>{}(key) % shardCount == shardIndex) {
            return key;
        }
    }
    return {};
}

void InsertReady(TreeContainer &tree, const std::string &key, const TreeTestValue &value)
{
    ASSERT_EQ(tree.Insert(key, value), MMC_OK);
    ASSERT_EQ(tree.MarkEvictionReadyIfMatch(key, value), MMC_OK);
}

TEST(MmcMetaContainerTreeTest, PromoteDoesNotChangeFifoOrder)
{
    auto tree = MakeTree();
    const TreeTestValue first{1U, MEDIA_HBM};
    const TreeTestValue second{2U, MEDIA_HBM};
    InsertReady(*tree, "first", first);
    InsertReady(*tree, "second", second);

    ASSERT_EQ(tree->Promote("first"), MMC_OK);
    const auto candidates = tree->GetEvictCandidateKeys(MEDIA_HBM, 2U);

    ASSERT_EQ(candidates.size(), 2U);
    EXPECT_EQ(candidates[0], "first");
    EXPECT_EQ(candidates[1], "second");
}

TEST(MmcMetaContainerTreeTest, GlobalHeapOrdersLeavesAcrossShards)
{
    constexpr size_t kShardCount = 2U;
    auto tree = MakeTree(kShardCount);
    const std::string oldestKey = FindKeyForShard(1U, kShardCount);
    const std::string newestKey = FindKeyForShard(0U, kShardCount);
    ASSERT_FALSE(oldestKey.empty());
    ASSERT_FALSE(newestKey.empty());

    InsertReady(*tree, oldestKey, {1U, MEDIA_HBM});
    InsertReady(*tree, newestKey, {2U, MEDIA_HBM});

    const auto candidates = tree->GetEvictCandidateKeys(MEDIA_HBM, kShardCount);
    ASSERT_EQ(candidates.size(), kShardCount);
    EXPECT_EQ(candidates[0], oldestKey);
    EXPECT_EQ(candidates[1], newestKey);
}

TEST(MmcMetaContainerTreeTest, SameMediumChildBlocksParent)
{
    auto tree = MakeTree();
    const TreeTestValue parent{1U, MEDIA_HBM};
    const TreeTestValue child{2U, MEDIA_HBM};
    InsertReady(*tree, "parent", parent);
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);

    auto candidates = tree->GetEvictCandidateKeys(MEDIA_HBM, 2U);
    ASSERT_EQ(candidates.size(), 1U);
    EXPECT_EQ(candidates[0], "child");

    ASSERT_EQ(tree->EraseIfMatch("child", child), MMC_OK);
    candidates = tree->GetEvictCandidateKeys(MEDIA_HBM, 1U);
    ASSERT_EQ(candidates.size(), 1U);
    EXPECT_EQ(candidates[0], "parent");
}

TEST(MmcMetaContainerTreeTest, ChildInAnotherMediumDoesNotBlockParent)
{
    auto tree = MakeTree();
    const TreeTestValue parent{1U, MEDIA_HBM};
    const TreeTestValue child{2U, MEDIA_DRAM};
    InsertReady(*tree, "parent", parent);
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);

    const auto hbmCandidates = tree->GetEvictCandidateKeys(MEDIA_HBM, 1U);
    const auto dramCandidates = tree->GetEvictCandidateKeys(MEDIA_DRAM, 1U);
    ASSERT_EQ(hbmCandidates.size(), 1U);
    ASSERT_EQ(dramCandidates.size(), 1U);
    EXPECT_EQ(hbmCandidates[0], "parent");
    EXPECT_EQ(dramCandidates[0], "child");
}

TEST(MmcMetaContainerTreeTest, MediaMoveUpdatesParentEligibility)
{
    auto tree = MakeTree();
    const TreeTestValue parent{1U, MEDIA_DRAM};
    const TreeTestValue child{2U, MEDIA_DRAM};
    InsertReady(*tree, "parent", parent);
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);
    ASSERT_EQ(tree->GetEvictCandidateKeys(MEDIA_DRAM, 2U), std::vector<std::string>({"child"}));

    ASSERT_EQ(tree->InsertLruIfMatch("child", child, MEDIA_HBM), MMC_OK);
    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_DRAM, 1U), std::vector<std::string>({"parent"}));
    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_HBM, 1U), std::vector<std::string>({"child"}));
}

TEST(MmcMetaContainerTreeTest, DetachedChildrenAreRestoredWhenParentAppears)
{
    auto tree = MakeTree();
    const TreeTestValue child{1U, MEDIA_HBM};
    const TreeTestValue parent{2U, MEDIA_HBM};
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);
    InsertReady(*tree, "parent", parent);

    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_HBM, 2U), std::vector<std::string>({"child"}));
    ASSERT_EQ(tree->EraseIfMatch("child", child), MMC_OK);
    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_HBM, 1U), std::vector<std::string>({"parent"}));
}

TEST(MmcMetaContainerTreeTest, RemovingNonGlobalLeafPreservesItsChildren)
{
    auto tree = MakeTree();
    const TreeTestValue parent{1U, MEDIA_HBM};
    const TreeTestValue child{2U, MEDIA_DRAM};
    InsertReady(*tree, "parent", parent);
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);
    ASSERT_EQ(tree->EraseIfMatch("parent", parent), MMC_OK);

    InsertReady(*tree, "parent", parent);
    ASSERT_EQ(tree->InsertLruIfMatch("child", child, MEDIA_HBM), MMC_OK);

    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_HBM, 2U), std::vector<std::string>({"child"}));
}

TEST(MmcMetaContainerTreeTest, FailedEvictionRequeuesCandidate)
{
    auto tree = MakeTree();
    const TreeTestValue value{1U, MEDIA_HBM};
    InsertReady(*tree, "key", value);

    const std::vector<std::pair<uint16_t, uint16_t>> watermarks(
        static_cast<size_t>(MEDIA_NONE), {kTestHighWatermark, kTestLowWatermark});
    tree->MultiLevelElimination(watermarks, {MEDIA_HBM}, {kTestHighWatermark},
                                [](const std::string &, const TreeTestValue &, MediaType) {
                                    return EvictResult::FAIL;
                                });

    EXPECT_EQ(tree->GetEvictCandidateKeys(MEDIA_HBM, 1U), std::vector<std::string>({"key"}));
}

TEST(MmcMetaContainerTreeTest, EvictionExposesParentDuringSamePass)
{
    auto tree = MakeTree();
    const TreeTestValue parent{1U, MEDIA_HBM};
    const TreeTestValue child{2U, MEDIA_HBM};
    InsertReady(*tree, "parent", parent);
    InsertReady(*tree, "child", child);
    ASSERT_EQ(tree->RegisterEvictionParentIfMatch("child", child, "parent"), MMC_OK);

    const std::vector<std::pair<uint16_t, uint16_t>> watermarks(
        static_cast<size_t>(MEDIA_NONE), {kTestHighWatermark, kTestLowWatermark});
    tree->MultiLevelElimination(watermarks, {MEDIA_HBM}, {kTestHighWatermark},
                                [](const std::string &, const TreeTestValue &, MediaType) {
                                    return EvictResult::REMOVE;
                                });

    EXPECT_EQ(tree->GetKeyCount(), 0U);
}

} // namespace
} // namespace mmc
} // namespace ock
