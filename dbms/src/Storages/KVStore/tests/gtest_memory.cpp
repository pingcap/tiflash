// Copyright 2025 PingCAP, Inc.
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

#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/MemoryTracker.h>
#include <Debug/MockKVStore/MockSSTGenerator.h>
#include <Debug/MockKVStore/MockUtils.h>
#include <Debug/MockTiDB.h>
#include <Debug/dbgTools.h>
#include <RaftStoreProxyFFI/ColumnFamily.h>
#include <Storages/KVStore/Decode/RegionDataRead.h>
#include <Storages/KVStore/KVStorePayloadDeltaBatcher.h>
#include <Storages/KVStore/MultiRaft/ApplySnapshot.h>
#include <Storages/KVStore/Read/LearnerRead.h>
#include <Storages/KVStore/Region.h>
#include <Storages/KVStore/TMTContext.h>
#include <Storages/KVStore/tests/region_kvstore_test.h>
#include <Storages/RegionQueryInfo.h>
#include <common/config_common.h> // Included for `USE_JEMALLOC`

#include <array>
#include <ext/scope_guard.h>
#include <memory>
#include <thread>
#include <utility>

extern std::atomic<Int64> real_rss;

namespace CurrentMetrics
{
extern const Metric MemoryTrackingKVStore;
}

namespace DB::tests
{
using namespace DB::RecordKVFormat;

static constexpr auto subthreshold_payload_size
    = static_cast<size_t>(KVStorePayloadDeltaBatcher::payload_report_threshold / 3);

static std::string makeValueForPayloadSize(const TiKVKey & key, size_t payload_size)
{
    const auto key_size = key.dataSize();
    RUNTIME_CHECK_MSG(payload_size > key_size, "Payload size {} must exceed key size {}", payload_size, key_size);
    return std::string(payload_size - key_size, 'a');
}

// Only the test thread and its opted-in workers publish to this root.
class ScopedKVStoreMemoryTracker
{
public:
    ScopedKVStoreMemoryTracker()
        : previous_root(switchRoot(root))
    {
        // The unit test harness leaves the production root's amount metric unset.
        root->setAmountMetric(CurrentMetrics::MemoryTrackingKVStore);
    }

    ScopedKVStoreMemoryTracker(const ScopedKVStoreMemoryTracker &) = delete;
    ScopedKVStoreMemoryTracker & operator=(const ScopedKVStoreMemoryTracker &) = delete;

    ~ScopedKVStoreMemoryTracker()
    {
        switchRoot(previous_root);
        root->reset();
    }

    // Join bound workers before leaving the scope so their TLS destructors can flush.
    void bindWorkerThread() const { switchRoot(root); }
    Int64 get() const { return root->get(); }

    Int64 flushLocalAndGetKVStoreMemory() const
    {
        KVStorePayloadDeltaBatcher::getThreadLocalBatcher().flush();
        return get();
    }

private:
    static MemoryTrackerPtr switchRoot(const MemoryTrackerPtr & root)
    {
        auto & batcher = KVStorePayloadDeltaBatcher::getThreadLocalBatcher();
        batcher.flush();
        return std::exchange(batcher.root_tracker, root);
    }

    const MemoryTrackerPtr root = MemoryTracker::createGlobalRoot();
    const MemoryTrackerPtr previous_root;
};

class ScopedRegionKVStoreMemoryTracker : public ScopedKVStoreMemoryTracker
{
public:
    ScopedRegionKVStoreMemoryTracker(TMTContext & tmt_, KVStorePtr & kvstore_)
        : tmt(tmt_)
        , kvstore(kvstore_)
        , previous_kvstore(tmt.getKVStore())
    {}

    ~ScopedRegionKVStoreMemoryTracker()
    {
        // Destroy the test's Regions while the test root is still bound.
        if (tmt.getKVStore() != previous_kvstore)
            tmt.debugSetKVStore(previous_kvstore);
        kvstore.reset();
    }

private:
    TMTContext & tmt;
    KVStorePtr & kvstore;
    const KVStorePtr previous_kvstore;
};

TEST(RegionDataMemoryTest, CrossThreadReleaseBeforeAllocationIsReported)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto baseline = memory.flushLocalAndGetKVStoreMemory();
    const auto key = genKey(1, 1, 1);
    const auto value = makeValueForPayloadSize(key, subthreshold_payload_size);
    for (int i = 0; i < 3; ++i)
    {
        RegionData data;
        data.insert(ColumnFamilyType::Default, TiKVKey::copyFrom(key), TiKVValue::copyFrom(value));
        EXPECT_EQ(data.dataSize(), subthreshold_payload_size);
        const auto payload = static_cast<Int64>(data.dataSize());
        EXPECT_EQ(memory.get(), baseline);

        // The worker exits and submits its negative delta while the allocation is still pending here.
        std::thread remover([&] {
            memory.bindWorkerThread();
            data.remove(ColumnFamilyType::Default, key);
        });
        remover.join();
        EXPECT_EQ(data.dataSize(), 0);
        EXPECT_EQ(memory.get(), baseline - payload);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::MemoryTrackingKVStore), baseline - payload);
        EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::MemoryTrackingKVStore), baseline);
    }
}

TEST(RegionDataMemoryTest, PayloadAccountingAcrossWorkerLifetimes)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto baseline = memory.flushLocalAndGetKVStoreMemory();
    constexpr size_t worker_count = 4;
    const auto key = genKey(1, 1, 1);
    const auto value = makeValueForPayloadSize(key, subthreshold_payload_size);
    std::array<std::unique_ptr<RegionData>, worker_count> regions;
    std::array<std::thread, worker_count> workers;
    SCOPE_EXIT({
        for (auto & worker : workers)
        {
            if (worker.joinable())
                worker.join();
        }
    });

    for (size_t i = 0; i < worker_count; ++i)
    {
        workers[i] = std::thread([&region = regions[i], &key, &value, &memory] {
            memory.bindWorkerThread();
            region = std::make_unique<RegionData>();
            region->insert(ColumnFamilyType::Default, TiKVKey::copyFrom(key), TiKVValue::copyFrom(value));
        });
    }
    for (auto & worker : workers)
        worker.join();

    // An unrelated worker can submit a residual delta between the baseline and the assertions.
    constexpr Int64 unrelated_delta = 1;
    std::thread([] {
        KVStorePayloadDeltaBatcher::add(unrelated_delta);
        // Cleanup subtracts this delta even if the TLS destructor stops flushing.
        KVStorePayloadDeltaBatcher::getThreadLocalBatcher().flush();
    }).join();
    SCOPE_EXIT({ root_of_kvstore_mem_trackers->addSignedDelta(-unrelated_delta); });

    Int64 total_payload = 0;
    for (const auto & region : regions)
    {
        ASSERT_NE(region, nullptr);
        ASSERT_EQ(region->dataSize(), subthreshold_payload_size);
        total_payload += static_cast<Int64>(region->dataSize());
    }
    // Each producer exits with a pending positive delta. Verify it was submitted before releasing the data.
    EXPECT_EQ(memory.get(), baseline + total_payload);

    for (size_t i = 0; i < worker_count - 1; ++i)
    {
        workers[i] = std::thread([region = std::move(regions[i]), &memory]() mutable {
            memory.bindWorkerThread();
            region.reset();
        });
    }
    for (size_t i = 0; i < worker_count - 1; ++i)
        workers[i].join();

    const auto last_payload = static_cast<Int64>(regions.back()->dataSize());
    EXPECT_EQ(memory.get(), baseline + last_payload);

    // Submit a final nonzero delta after all workers exit to publish a fresh metric snapshot.
    regions.back().reset();
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline);
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::MemoryTrackingKVStore), baseline);
}

TEST(RegionDataMemoryTest, AssignTransfersPayloadAccounting)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto baseline = memory.flushLocalAndGetKVStoreMemory();
    const auto table_ctx = createRegionTableCtx();
    auto source = std::make_unique<RegionData>();
    source->insert(
        ColumnFamilyType::Lock,
        genKey(1, 1),
        RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 1, 20));
    const auto payload = static_cast<Int64>(source->dataSize());
    const auto total = static_cast<Int64>(source->totalSize());
    ASSERT_GT(total, payload);
    source->setRegionTableCtx(table_ctx);
    EXPECT_EQ(table_ctx->table_size.load(), total);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline + payload);

    {
        RegionData destination;
        destination.assignRegionData(std::move(*source));
        EXPECT_EQ(source->dataSize(), 0);
        EXPECT_EQ(static_cast<Int64>(destination.dataSize()), payload);

        source.reset();
        EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline + payload);
        EXPECT_EQ(table_ctx->table_size.load(), total);
    }
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline);
    EXPECT_EQ(table_ctx->table_size.load(), 0);
}

TEST(RegionDataMemoryTest, ClearAllDataKeepsTableAccounting)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto table_ctx = createRegionTableCtx();
    auto region = RegionBench::makeRegionForTable(1, 1, 0, 10);
    region->setRegionTableCtx(table_ctx);
    region->insertDebug(
        "lock",
        genKey(1, 1),
        RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 1, 20));
    const auto payload = static_cast<Int64>(region->dataSize());
    const auto total = static_cast<Int64>(region->getData().totalSize());
    ASSERT_GT(total, payload);
    EXPECT_EQ(table_ctx->table_size.load(), total);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), payload);

    region->clearAllData();
    EXPECT_EQ(region->getRegionTableCtx(), table_ctx);
    EXPECT_EQ(region->getData().totalSize(), 0);
    EXPECT_EQ(table_ctx->table_size.load(), 0);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), 0);

    region->insertDebug("default", genKey(1, 2, 1), TiKVValue("payload"));
    const auto refill_payload = static_cast<Int64>(region->dataSize());
    ASSERT_GT(refill_payload, 0);
    EXPECT_EQ(table_ctx->table_size.load(), refill_payload);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), refill_payload);
}

TEST(RegionDataMemoryTest, RebindingMovesTableAccounting)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto first_ctx = createRegionTableCtx();
    const auto second_ctx = createRegionTableCtx();
    auto region = RegionBench::makeRegionForTable(1, 1, 0, 10);
    region->insertDebug(
        "lock",
        genKey(1, 1),
        RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 1, 20));
    const auto payload = static_cast<Int64>(region->dataSize());
    const auto total = static_cast<Int64>(region->getData().totalSize());
    ASSERT_GT(total, payload);

    region->setRegionTableCtx(first_ctx);
    EXPECT_EQ(first_ctx->table_size.load(), total);
    region->setRegionTableCtx(second_ctx);
    EXPECT_EQ(region->getRegionTableCtx(), second_ctx);
    EXPECT_EQ(first_ctx->table_size.load(), 0);
    EXPECT_EQ(second_ctx->table_size.load(), total);

    region->setRegionTableCtx(nullptr);
    EXPECT_EQ(region->getRegionTableCtx(), nullptr);
    EXPECT_EQ(second_ctx->table_size.load(), 0);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), payload);
}

TEST(RegionDataMemoryTest, MergeTracksPayloadFromAnotherThread)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto key = genKey(1, 1, 1);
    const auto value = makeValueForPayloadSize(key, subthreshold_payload_size);
    constexpr auto payload = static_cast<Int64>(subthreshold_payload_size);

    {
        RegionData destination;
        auto source = std::make_unique<RegionData>();
        std::thread([&] {
            memory.bindWorkerThread();
            source->insert(ColumnFamilyType::Default, TiKVKey::copyFrom(key), TiKVValue::copyFrom(value));
        }).join();
        ASSERT_EQ(source->dataSize(), subthreshold_payload_size);
        EXPECT_EQ(memory.get(), payload);

        // As in parallel prehandle, the merge copies entries while the worker's Region still owns them.
        destination.mergeFrom(*source);
        EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), 2 * payload);
        source.reset();
        EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), payload);
    }
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), 0);
}

TEST_F(RegionKVStoreTest, CrossTableSplitTransfersTableAccounting)
try
{
    auto & tmt = TiFlashTestEnv::getGlobalContext().getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    auto & kvs = getKVS();
    auto & region_table = tmt.getRegionTable();
    constexpr TableID parent_table = 1;
    constexpr TableID child_table = 2;
    constexpr RegionID parent_id = 1;
    constexpr RegionID child_id = 2;
    const auto start = genKey(parent_table, 0).toString();
    const auto split = genKey(child_table, 0).toString();
    const auto end = genKey(child_table, 10).toString();
    proxy_instance->debugAddRegions(kvs, tmt, {parent_id}, {{start, end}});

    auto parent = kvs.getRegion(parent_id);
    ASSERT_NE(parent, nullptr);
    parent->insertDebug("default", genKey(parent_table, 1, 1), TiKVValue("parent"));
    const auto parent_size = parent->getData().totalSize();
    parent->insertDebug(
        "lock",
        genKey(child_table, 1),
        RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 1, 20));
    const auto total_size = parent->getData().totalSize();
    ASSERT_GT(total_size, parent_size);
    const auto payload = memory.flushLocalAndGetKVStoreMemory();
    ASSERT_EQ(region_table.getTableRegionSize(NullspaceID, parent_table), total_size);
    ASSERT_EQ(region_table.getTableRegionSize(NullspaceID, child_table), 0);

    auto [request, response] = MockRaftStoreProxy::composeBatchSplit(
        {parent_id, child_id},
        {{start, split}, {split, end}},
        parent->cloneMetaRegion().region_epoch());
    ASSERT_EQ(
        kvs.handleAdminRaftCmd(std::move(request), std::move(response), parent_id, parent->appliedIndex() + 1, 5, tmt),
        EngineStoreApplyRes::Persist);

    auto child = kvs.getRegion(child_id);
    ASSERT_NE(child, nullptr);
    EXPECT_EQ(child->getMappedTableID(), child_table);
    EXPECT_EQ(parent->getData().totalSize(), parent_size);
    EXPECT_EQ(child->getData().totalSize(), total_size - parent_size);
    EXPECT_EQ(region_table.getTableRegionSize(NullspaceID, parent_table), parent_size);
    EXPECT_EQ(region_table.getTableRegionSize(NullspaceID, child_table), child->getData().totalSize());
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), payload);
}
CATCH

TEST_F(RegionKVStoreTest, BatchesPayloadAcrossRaftApplies)
try
{
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & tmt = ctx.getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    initStorages();
    auto & kvs = getKVS();
    const auto table_id = proxy_instance->bootstrapTable(ctx, kvs, tmt);
    constexpr RegionID first_id = 1;
    constexpr RegionID second_id = 2;
    proxy_instance->debugAddRegions(
        kvs,
        tmt,
        {first_id, second_id},
        {{genKey(table_id, 0), genKey(table_id, 10)}, {genKey(table_id, 10), genKey(table_id, 20)}});
    auto first = kvs.getRegion(first_id);
    auto second = kvs.getRegion(second_id);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);

    MockRaftStoreProxy::FailCond cond;
    const auto baseline = memory.flushLocalAndGetKVStoreMemory();
    // Cross the threshold on the third apply.
    constexpr size_t payload_per_apply = subthreshold_payload_size + 1;
    auto apply = [&](RegionID region_id, HandleID handle) {
        const auto key = genKey(table_id, handle, 1);
        auto [index, term] = proxy_instance->rawWrite(
            region_id,
            {key.getStr()},
            {makeValueForPayloadSize(key, payload_per_apply)},
            {WriteCmdType::Put},
            {ColumnFamilyType::Default});
        proxy_instance->doApply(kvs, tmt, cond, region_id, index);
    };

    apply(first_id, 1);
    apply(second_id, 11);
    ASSERT_EQ(first->dataSize(), payload_per_apply);
    ASSERT_EQ(second->dataSize(), payload_per_apply);
    EXPECT_EQ(memory.get(), baseline);

    apply(first_id, 2);
    const auto reported = baseline + static_cast<Int64>(first->dataSize()) + static_cast<Int64>(second->dataSize());
    EXPECT_EQ(memory.get(), reported);

    first->removeDebug("default", genKey(table_id, 1, 1));
    second->removeDebug("default", genKey(table_id, 11, 1));
    EXPECT_EQ(memory.get(), reported);
    first->removeDebug("default", genKey(table_id, 2, 1));
    EXPECT_EQ(memory.get(), baseline);
}
CATCH

TEST_F(RegionKVStoreTest, IngestSSTBatchesPayloadBelowThreshold)
try
{
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & tmt = ctx.getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    initStorages();
    auto & kvs = getKVS();
    const auto table_id = proxy_instance->bootstrapTable(ctx, kvs, tmt);
    constexpr RegionID region_id = 1;
    proxy_instance->bootstrapWithRegion(kvs, tmt, region_id, std::make_pair(genKey(table_id, 0), genKey(table_id, 10)));
    auto region = kvs.getRegion(region_id);
    ASSERT_NE(region, nullptr);

    MockSSTReader::getMockSSTData().clear();
    MockSSTGenerator default_cf{region_id, table_id, ColumnFamilyType::Default};
    const std::array keys{genKey(table_id, 1, 1), genKey(table_id, 2, 1)};
    // Leave room below the threshold for the temporary copy during the second ingest.
    constexpr auto payload_size = static_cast<size_t>(KVStorePayloadDeltaBatcher::payload_report_threshold / 4);
    for (const auto & key : keys)
    {
        default_cf.insert_raw(key.getStr(), makeValueForPayloadSize(key, payload_size));
        default_cf.finish_file();
    }
    default_cf.freeze();
    const auto ssts = default_cf.ssts();
    ASSERT_EQ(ssts.size(), keys.size());
    const auto table_ctx = region->getRegionTableCtx();
    ASSERT_NE(table_ctx, nullptr);
    const auto initial_table_size = table_ctx->table_size.load();
    const auto baseline = memory.flushLocalAndGetKVStoreMemory();
    size_t ingested_payload = 0;
    for (const auto & sst : ssts)
    {
        kvs.handleIngestSST(region_id, {&sst, 1}, region->appliedIndex() + 1, 1, tmt);
        ingested_payload += payload_size;
        ASSERT_EQ(region->dataSize(), ingested_payload);
        EXPECT_EQ(table_ctx->table_size.load(), initial_table_size + static_cast<Int64>(ingested_payload));
        EXPECT_EQ(memory.get(), baseline);
    }
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline + static_cast<Int64>(ingested_payload));
    for (const auto & key : keys)
        region->removeDebug("default", key);
    EXPECT_EQ(table_ctx->table_size.load(), initial_table_size);
    EXPECT_EQ(memory.flushLocalAndGetKVStoreMemory(), baseline);
}
CATCH


TEST_F(RegionKVStoreTest, MemoryTracker1)
try
{
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & tmt = ctx.getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    initStorages();
    KVStore & kvs = getKVS();
    ctx.getTMTContext().debugSetKVStore(kvstore);
    auto table_id = proxy_instance->bootstrapTable(ctx, kvs, ctx.getTMTContext());
    MockRaftStoreProxy::FailCond cond;
    const auto decoded_lock_size = sizeof(DecodedLockCFValue) + sizeof(DecodedLockCFValue::Inner);

    auto & region_table = ctx.getTMTContext().getRegionTable();
    auto getStartEnd = [&](RegionID region_id) {
        return std::make_pair(
            RecordKVFormat::genKey(table_id, region_id),
            RecordKVFormat::genKey(table_id, region_id + 99));
    };
    auto pickKey = [&](RegionID region_id, UInt64 number) {
        return RecordKVFormat::genKey(table_id, region_id + number, 111);
    };
    auto pickWriteDefault = [&](RegionID, UInt64) {
        return proxy_instance->generateTiKVKeyValue(111, 999);
    };
    auto pickLock = [&](RegionID region_id, UInt64 number) {
        return RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", region_id + number, 999)
            .toString();
    };
    real_rss.store(1);
    kvs.setKVStoreMemoryLimit(1);
    {
        // default
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionID region_id = 4100;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        auto kvr1 = kvs.getRegion(region_id);
        auto [index, term]
            = proxy_instance
                  ->rawWrite(region_id, {str_key}, {str_val_default}, {WriteCmdType::Put}, {ColumnFamilyType::Default});
        UNUSED(term);
        proxy_instance->doApply(kvs, ctx.getTMTContext(), cond, region_id, index);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        ASSERT_EQ(kvr1->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(kvr1->dataSize(), kvr1->getData().totalSize());
        ASSERT_EQ(kvr1->getData().totalSize(), region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // lock
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionID region_id = 4200;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        auto kvr1 = kvs.getRegion(4100);
        auto kvr2 = kvs.getRegion(region_id);
        auto [index, term]
            = proxy_instance
                  ->rawWrite(region_id, {str_key}, {str_lock_value}, {WriteCmdType::Put}, {ColumnFamilyType::Lock});
        UNUSED(term);
        proxy_instance->doApply(kvs, ctx.getTMTContext(), cond, region_id, index);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_lock_value.size());
        ASSERT_EQ(kvr2->dataSize(), str_key.dataSize() + str_lock_value.size());
        ASSERT_EQ(kvr2->dataSize() + decoded_lock_size, kvr2->getData().totalSize());
        ASSERT_EQ(
            kvr2->getData().totalSize() + kvr1->getData().totalSize(),
            region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // lock with large txn
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionID region_id = 4300;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        auto kvr1 = kvs.getRegion(4100);
        auto kvr2 = kvs.getRegion(4200);
        auto kvr3 = kvs.getRegion(region_id);
        ASSERT_NE(kvr3, nullptr);
        std::string short_value = "value";
        auto lock_for_update_ts = 7777, txn_size = 1;
        const std::vector<std::string> & async_commit = {"s1", "s2"};
        const std::vector<uint64_t> & rollback = {3, 4};
        auto lock_value2 = DB::RegionBench::encodeFullLockCfValue(
            Region::DelFlag,
            "primary key",
            421321,
            std::numeric_limits<UInt64>::max(),
            &short_value,
            66666,
            lock_for_update_ts,
            txn_size,
            async_commit,
            rollback,
            1111);
        auto [index, term]
            = proxy_instance
                  ->rawWrite(region_id, {str_key}, {str_lock_value}, {WriteCmdType::Put}, {ColumnFamilyType::Lock});
        UNUSED(term);
        proxy_instance->doApply(kvs, ctx.getTMTContext(), cond, region_id, index);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_lock_value.size());
        ASSERT_EQ(kvr3->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(kvr3->dataSize() + decoded_lock_size, kvr3->getData().totalSize());
        ASSERT_EQ(
            kvr3->getData().totalSize() + kvr2->getData().totalSize() + kvr1->getData().totalSize(),
            region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // insert & remove
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionID region_id = 5000;
        auto origin_table_size = region_table.getTableRegionSize(NullspaceID, table_id);
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        auto delta = str_key.dataSize() + str_val_default.size();
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, delta);
        ASSERT_EQ(region_table.getTableRegionSize(NullspaceID, table_id), origin_table_size + delta);
        region->removeDebug("default", TiKVKey::copyFrom(str_key));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, 0);
        ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        ASSERT_EQ(region_table.getTableRegionSize(NullspaceID, table_id), origin_table_size);
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // insert
        RegionID region_id = 6000;
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // commit
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);

        RegionID region_id = 8000;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        region->insertFromSnap(tmt, "write", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_write));
        ASSERT_EQ(
            str_key.dataSize() * 2 + str_val_default.size() + str_val_write.size(),
            region_table.getTableRegionSize(NullspaceID, table_id));
        std::optional<RegionDataReadInfoList> data_list_read = ReadRegionCommitCache(region, true);
        ASSERT_TRUE(data_list_read);
        ASSERT_EQ(1, data_list_read->size());
        RemoveRegionCommitCache(region, *data_list_read);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, 0);
        ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        ASSERT_EQ(0, region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
    }
    {
        // commit by handleWriteRaftCmd
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);

        RegionID region_id = 8100;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        {
            auto [view, holder] = MockRaftStoreProxy::createWriteCmdsView(
                {str_key, str_key},
                {str_val_default, str_val_write},
                {WriteCmdType::Put, WriteCmdType::Put},
                {ColumnFamilyType::Default, ColumnFamilyType::Write});
            region->handleWriteRaftCmd(view, 66, 6, ctx.getTMTContext());
            ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, 0);
            ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
            ASSERT_EQ(region->dataSize(), region->getData().totalSize());
            ASSERT_EQ(0, region_table.getTableRegionSize(NullspaceID, table_id));
            ASSERT_EQ(kvs.debug_memory_limit_warning_count, 1);
        }
        {
            auto [view, holder] = MockRaftStoreProxy::createWriteCmdsView(
                {str_key},
                {str_lock_value},
                {WriteCmdType::Put},
                {ColumnFamilyType::Lock});
            region->handleWriteRaftCmd(view, 67, 6, ctx.getTMTContext());
            ASSERT_EQ(kvs.debug_memory_limit_warning_count, 2);
        }
    }
    {
        // split & merge
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionID region_id = 12000;
        RegionID region_id2 = 12002;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 22);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 22);
        auto str_lock_value = pickLock(region_id, 22);
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        memory.flushLocalAndGetKVStoreMemory();
        const auto reported = region->dataSize();
        auto str_key2 = pickKey(region_id, 80);
        auto [str_val_write2, str_val_default2] = pickWriteDefault(region_id, 80);
        auto str_lock_value2 = pickLock(region_id, 80);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key2), TiKVValue::copyFrom(str_val_default2));
        auto original_size = region_table.getTableRegionSize(NullspaceID, table_id);
        auto expected = str_key.dataSize() + str_val_default.size() + str_key2.dataSize() + str_val_default2.size();
        ASSERT_EQ(memory.get() - baseline, reported);
        ASSERT_EQ(region->dataSize(), expected);
        auto new_region = splitRegion(
            region,
            RegionMeta(
                RegionBench::createPeer(region_id + 1, true),
                RegionBench::createMetaRegion(region_id2, table_id, 12050, 12099),
                initialApplyState()));
        ASSERT_EQ(original_size, region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(memory.get() - baseline, reported);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        ASSERT_EQ(region->dataSize(), str_key.dataSize() + str_val_default.size());
        ASSERT_EQ(new_region->dataSize(), str_key2.dataSize() + str_val_default2.size());
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        ASSERT_EQ(new_region->dataSize(), new_region->getData().totalSize());
        region->mergeDataFrom(*new_region);
        ASSERT_EQ(
            original_size + new_region->getData().totalSize(),
            region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected + new_region->dataSize());
        ASSERT_EQ(region->dataSize(), expected);
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        ASSERT_EQ(new_region->dataSize(), new_region->getData().totalSize());
        new_region.reset();
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        ASSERT_EQ(original_size, region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 2);
    }
    {
        // split & merge with lock
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        RegionID region_id = 13100;
        RegionID region_id2 = 13102;
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 22);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 22);
        auto str_lock_value = pickLock(region_id, 22);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "lock", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_lock_value));
        auto expected = str_key.dataSize() + str_lock_value.size();
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        auto str_key2 = pickKey(region_id, 80);
        std::string short_value(97, 'a');
        auto str_lock_value2
            = RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 13180, 111, &short_value)
                  .toString();
        region->insertFromSnap(tmt, "lock", TiKVKey::copyFrom(str_key2), TiKVValue::copyFrom(str_lock_value2));
        auto original_size = region_table.getTableRegionSize(NullspaceID, table_id);
        expected += str_key2.dataSize() + str_lock_value2.size();
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        auto new_region = splitRegion(
            region,
            RegionMeta(
                RegionBench::createPeer(region_id + 1, true),
                RegionBench::createMetaRegion(region_id2, table_id, 13150, 13199),
                initialApplyState()));
        ASSERT_EQ(original_size, region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        ASSERT_EQ(region->dataSize(), str_key.dataSize() + str_lock_value.size());
        ASSERT_EQ(region->getData().totalSize(), region->dataSize() + decoded_lock_size);
        ASSERT_EQ(new_region->dataSize(), str_key2.dataSize() + str_lock_value2.size());
        ASSERT_EQ(new_region->getData().totalSize(), new_region->dataSize() + decoded_lock_size);
        region->mergeDataFrom(*new_region);
        ASSERT_EQ(
            original_size + new_region->getData().totalSize(),
            region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected + new_region->dataSize());
        new_region.reset();
        ASSERT_EQ(original_size, region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        ASSERT_EQ(region->dataSize(), expected);
        ASSERT_EQ(region->getData().totalSize(), region->dataSize() + 2 * decoded_lock_size);

        // replace a lock
        region->insertFromSnap(tmt, "lock", TiKVKey::copyFrom(str_key2), TiKVValue::copyFrom(str_lock_value2));
        auto str_lock_value2_2
            = RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", 13022, 111).toString();
        region->insertFromSnap(tmt, "lock", TiKVKey::copyFrom(str_key2), TiKVValue::copyFrom(str_lock_value2_2));
        expected -= short_value.size();
        expected -= 2; // Short value prefix and length
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, expected);
        ASSERT_EQ(region->dataSize(), expected);
        ASSERT_EQ(region->getData().totalSize(), region->dataSize() + 2 * decoded_lock_size);
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 2);
    }
    {
        // insert & snapshot
        UInt64 region_id = 14100;
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        auto [start, end] = getStartEnd(region_id);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        ASSERT_NE(region, nullptr);

        auto str_key2 = pickKey(region_id, 20);
        auto [str_val_write2, str_val_default2] = pickWriteDefault(region_id, 20);
        auto str_lock_value2 = pickLock(region_id, 20);

        auto str_key3 = pickKey(region_id, 80);
        auto [str_val_write3, str_val_default3] = pickWriteDefault(region_id, 80);
        auto str_lock_value3 = pickLock(region_id, 80);

        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key3), TiKVValue::copyFrom(str_val_default3));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key3.dataSize() + str_val_default3.size());
        ASSERT_EQ(region->dataSize(), str_key3.dataSize() + str_val_default3.size());
        ASSERT_EQ(region->getData().totalSize(), region->dataSize());

        MockSSTReader::getMockSSTData().clear();
        MockSSTGenerator default_cf{region_id, table_id, ColumnFamilyType::Default};
        default_cf.insert(14180, str_val_default2);
        default_cf.finish_file();
        default_cf.freeze();
        kvs.mutProxyHelperUnsafe()->sst_reader_interfaces = make_mock_sst_reader_interface();
        proxy_instance->snapshot(kvs, ctx.getTMTContext(), region_id, {default_cf}, 0, 0, std::nullopt);
        ASSERT_EQ(region->dataSize(), str_key2.dataSize() + str_val_default2.size());
        ASSERT_EQ(region->getData().totalSize(), region->dataSize());
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key2.dataSize() + str_val_default2.size());
        ASSERT_EQ(region->dataSize(), region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 3);
    }
    {
        // prehandle snapshot and drop
        UInt64 region_id = 14200;
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        auto [start, end] = getStartEnd(region_id);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        ASSERT_NE(region, nullptr);

        auto str_key2 = pickKey(region_id, 20);
        auto [str_val_write2, str_val_default2] = pickWriteDefault(region_id, 20);
        auto str_lock_value2 = pickLock(region_id, 20);

        MockSSTReader::getMockSSTData().clear();
        MockSSTGenerator default_cf{region_id, table_id, ColumnFamilyType::Default};
        default_cf.insert(14280, str_val_default2);
        default_cf.finish_file();
        default_cf.freeze();
        kvs.mutProxyHelperUnsafe()->sst_reader_interfaces = make_mock_sst_reader_interface();
        proxy_instance->snapshot(kvs, ctx.getTMTContext(), region_id, {default_cf}, 0, 0, std::nullopt, [&]() {
            ASSERT_EQ(
                region_table.getTableRegionSize(NullspaceID, table_id),
                str_key2.dataSize() + str_val_default2.size());
        });
        ASSERT_EQ(region->dataSize(), 0);
        ASSERT_EQ(region->getData().totalSize(), 0);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, 0);
        ASSERT_EQ(region_table.getTableRegionSize(NullspaceID, table_id), 0);
        ASSERT_EQ(kvs.debug_memory_limit_warning_count, 4);
    }
    {
        // assign
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        RegionID region_id = 15100;
        RegionID region_id2 = 15200;
        auto [start1, end1] = getStartEnd(1100);
        auto [start2, end2] = getStartEnd(1200);
        proxy_instance
            ->debugAddRegions(kvs, ctx.getTMTContext(), {region_id, region_id2}, {{start1, end1}, {start2, end2}});
        RegionPtr region = kvs.getRegion(region_id);
        RegionPtr region2 = kvs.getRegion(region_id2);

        auto str_key = pickKey(region_id, 70);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 70);
        auto str_lock_value = pickLock(region_id, 70);

        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());

        auto str_key2 = pickKey(region_id, 80);
        auto [str_val_write2, str_val_default2] = pickWriteDefault(region_id, 80);
        auto str_lock_value2 = pickLock(region_id, 80);
        region2->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key2), TiKVValue::copyFrom(str_val_default2));
        region2->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));

        region->assignRegion(std::move(*region2));
        ASSERT_EQ(
            memory.flushLocalAndGetKVStoreMemory() - baseline,
            str_key.dataSize() + str_val_default.size() + str_key2.dataSize() + str_val_default2.size());
        ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(region->dataSize(), region_table.getTableRegionSize(NullspaceID, table_id));
        ASSERT_EQ(
            region->dataSize(),
            str_key.dataSize() + str_val_default.size() + str_key2.dataSize() + str_val_default2.size());
        ASSERT_EQ(region->getData().totalSize(), region->dataSize());
        // `region2` is not allowed to access after move, however, we assert here in order to make sure the logic.
        ASSERT_EQ(region2->dataSize(), 0);
        ASSERT_EQ(region2->getData().totalSize(), region2->dataSize());
    }
    {
        // remove region
        RegionID region_id = 16000;
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        auto kvr1 = kvs.getRegion(region_id);
        auto [index, term]
            = proxy_instance
                  ->rawWrite(region_id, {str_key}, {str_val_default}, {WriteCmdType::Put}, {ColumnFamilyType::Default});
        UNUSED(term);
        proxy_instance->doApply(kvs, ctx.getTMTContext(), cond, region_id, index);
        kvs.handleDestroy(region_id, ctx.getTMTContext());
        ASSERT_EQ(0, region_table.getTableRegionSize(NullspaceID, table_id));
    }
}
CATCH

TEST_F(RegionKVStoreTest, MemoryTracker2)
try
{
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & tmt = ctx.getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    initStorages();
    KVStore & kvs = getKVS();
    ctx.getTMTContext().debugSetKVStore(kvstore);
    auto table_id = proxy_instance->bootstrapTable(ctx, kvs, ctx.getTMTContext());

    auto & region_table = ctx.getTMTContext().getRegionTable();
    auto getStartEnd = [&](RegionID region_id) {
        return std::make_pair(
            RecordKVFormat::genKey(table_id, region_id),
            RecordKVFormat::genKey(table_id, region_id + 99));
    };
    auto pickKey = [&](RegionID region_id, UInt64 number) {
        return RecordKVFormat::genKey(table_id, region_id + number, 111);
    };
    auto pickWriteDefault = [&](RegionID, UInt64) {
        return proxy_instance->generateTiKVKeyValue(111, 999);
    };
    auto pickLock = [&](RegionID region_id, UInt64 number) {
        return RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", region_id + number, 999)
            .toString();
    };
    {
        // reload
        RegionID region_id = 7000;
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        auto [start, end] = getStartEnd(region_id);
        auto str_key = pickKey(region_id, 1);
        auto [str_val_write, str_val_default] = pickWriteDefault(region_id, 1);
        auto str_lock_value = pickLock(region_id, 1);
        proxy_instance->debugAddRegions(kvs, ctx.getTMTContext(), {region_id}, {{start, end}});
        RegionPtr region = kvs.getRegion(region_id);
        region->insertFromSnap(tmt, "default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        tryPersistRegion(kvs, region_id);
        region.reset();
        auto & restored_kvs = reloadKVSFromDisk(false);
        ctx.getTMTContext().debugSetKVStore(kvstore);
        region_table.restore();
        region = restored_kvs.getRegion(region_id);
        ASSERT_NE(region, nullptr);
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        ASSERT_EQ(region->dataSize(), memory.flushLocalAndGetKVStoreMemory() - baseline);
        ASSERT_EQ(region->dataSize(), region->getData().totalSize());
        // Only this region is persisted.
        ASSERT_EQ(region->dataSize(), region_table.getTableRegionSize(NullspaceID, table_id));
    }
}
CATCH


std::tuple<RegionPtr, PrehandleResult> genPreHandlingRegion(
    KVStore & kvs,
    RegionID region_id,
    TableID table_id,
    HandleID start,
    HandleID end,
    RegionTable & region_table,
    TMTContext & tmt)
{
    UInt64 peer_id = 100000 + region_id; // gen a fake peer_id
    auto meta = RegionBench::createMetaRegion(
        region_id,
        table_id,
        start,
        end,
        /*maybe_epoch=*/std::nullopt,
        /*maybe_peers=*/std::vector<metapb::Peer>{RegionBench::createPeer(peer_id, true)});
    auto new_region = kvs.genRegionPtr(
        std::move(meta),
        peer_id,
        /*index*/ RAFT_INIT_LOG_INDEX,
        /*term*/ RAFT_INIT_LOG_TERM,
        region_table);
    // empty snapshot
    SSTViewVec snaps{.views = nullptr, .len = 0};
    auto prehandle_result = kvs.preHandleSnapshotToFiles(new_region, snaps, 20, RAFT_INIT_LOG_TERM, std::nullopt, tmt);
    return {new_region, prehandle_result};
}

// A unit test that Region being removed/created concurrently
TEST_F(RegionKVStoreTest, RegionTableBeingRecreated)
try
{
    LoggerPtr log = Logger::get();
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & tmt = ctx.getTMTContext();
    const ScopedRegionKVStoreMemoryTracker memory(tmt, kvstore);
    initStorages();
    KVStore & kvs = getKVS();
    ctx.getTMTContext().debugSetKVStore(kvstore);
    const auto table_id = proxy_instance->bootstrapTable(ctx, kvs, ctx.getTMTContext());

    auto & region_table = ctx.getTMTContext().getRegionTable();
    auto get_start_end = [&](Int64 range_beg, Int64 range_end) {
        return std::make_pair(RecordKVFormat::genKey(table_id, range_beg), RecordKVFormat::genKey(table_id, range_end));
    };

    const RegionID region_id_0 = 7000;
    {
        // Step 1: Generate a Region with region_id = 7000, range[100, 200)
        LOG_INFO(log, "Step 1");
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        region_table.debugClearTableRegionSize(NullspaceID, table_id);
        auto [start, end] = get_start_end(100, 200);
        proxy_instance->debugAddRegions(kvs, tmt, {region_id_0}, {{start, end}});

        RegionPtr region = kvs.getRegion(region_id_0);
        auto str_key = RecordKVFormat::genKey(table_id, 105, 111);
        auto [str_val_write, str_val_default] = proxy_instance->generateTiKVKeyValue(111, 999);
        auto str_lock_value
            = RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", region_id_0, 999)
                  .toString();
        region->insertDebug("default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        tryPersistRegion(kvs, region_id_0);
        LOG_INFO(log, "Step 1: table_size: {}", region->getRegionTableSize());
    }

    RegionID pre_handle_region_id_1 = 7001;
    RegionID pre_handle_region_id_2 = 7002;
    {
        // Step 2: Mock that Region with region_id = 7001, range[200, 300) being pre-handle
        LOG_INFO(log, "Step 2");
        auto && [new_region_1, pre_handle_res_1]
            = genPreHandlingRegion(kvs, pre_handle_region_id_1, table_id, 200, 300, region_table, tmt);
        ASSERT_NE(new_region_1, nullptr);

        {
            // check that Region 7000 and pre-handle Region 7001 should share the same table_ctx
            auto region_0 = kvs.getRegion(region_id_0);
            ASSERT_NE(region_0, nullptr);
            ASSERT_EQ(region_0->getRegionTableSize(), new_region_1->getRegionTableSize());
            ASSERT_EQ(region_0->getRegionTableCtx().get(), new_region_1->getRegionTableCtx().get());
            LOG_INFO(log, "Step 2: table_size: {}", region_0->getRegionTableSize());
        }

        {
            // Step 3: Mock that Region with region_id = 7000 is removed
            // (This could lead to the RegionTable::Table instance being removed
            // because no known Region belong to the table_id).
            LOG_INFO(log, "Step 3");
            kvs.removeRegion(
                region_id_0,
                /*remove_data*/ true,
                region_table,
                kvs.genTaskLock(),
                kvs.region_manager.genRegionTaskLock(region_id_0));
        }

        // Step 4: Mock that Region with region_id = 7002, range[300, 400) being pre-handle
        // after region 7000 is removed.
        LOG_INFO(log, "Step 4");
        auto && [new_region_2, pre_handle_res_2]
            = genPreHandlingRegion(kvs, pre_handle_region_id_2, table_id, 300, 400, region_table, tmt);
        ASSERT_NE(new_region_2, nullptr);
        // Step 5: apply the pre-handle-region-1 and pre-handle-region-2
        kvs.applyPreHandledSnapshot(
            RegionPtrWithSnapshotFiles{new_region_2, std::move(pre_handle_res_2.ingest_ids)},
            tmt);
        kvs.applyPreHandledSnapshot(
            RegionPtrWithSnapshotFiles{new_region_1, std::move(pre_handle_res_1.ingest_ids)},
            tmt);
        {
            // check that Region 7001 and Region 7002 should share the same table_ctx
            ASSERT_EQ(new_region_2->getRegionTableSize(), new_region_1->getRegionTableSize());
            ASSERT_EQ(new_region_2->getRegionTableCtx().get(), new_region_1->getRegionTableCtx().get());
            LOG_INFO(log, "Step 5: table_size: {}", new_region_2->getRegionTableSize());
        }
    }
    RegionID region_id_3 = 7003;
    {
        // Step 6: Mock that new Region is added after all
        LOG_INFO(log, "Step 5");
        auto [start, end] = get_start_end(300, 400);
        proxy_instance->debugAddRegions(kvs, tmt, {region_id_3}, {{start, end}});

        {
            // check that Region 7001, 7002, 7003 should share the same table_ctx
            auto pre_handle_region_1 = kvs.getRegion(pre_handle_region_id_1);
            auto pre_handle_region_2 = kvs.getRegion(pre_handle_region_id_2);
            ASSERT_EQ(pre_handle_region_1->getRegionTableSize(), pre_handle_region_2->getRegionTableSize());
            ASSERT_EQ(pre_handle_region_1->getRegionTableCtx().get(), pre_handle_region_2->getRegionTableCtx().get());
            auto region_3 = kvs.getRegion(region_id_3);
            ASSERT_EQ(pre_handle_region_1->getRegionTableSize(), region_3->getRegionTableSize());
            ASSERT_EQ(pre_handle_region_1->getRegionTableCtx().get(), region_3->getRegionTableCtx().get());
            LOG_INFO(log, "Step 6: table_size: {}", region_3->getRegionTableSize());
        }
    }
    {
        // Step 7: If we insert some data into Region 7003, the size of table_ctx of all Region should be updated
        const auto baseline = memory.flushLocalAndGetKVStoreMemory();
        RegionPtr region = kvs.getRegion(region_id_3);
        auto str_key = RecordKVFormat::genKey(table_id, 105, 120);
        auto [str_val_write, str_val_default] = proxy_instance->generateTiKVKeyValue(120, 999);
        auto str_lock_value
            = RecordKVFormat::encodeLockCfValue(RecordKVFormat::CFModifyFlag::PutFlag, "PK", region_id_0, 999)
                  .toString();
        region->insertDebug("default", TiKVKey::copyFrom(str_key), TiKVValue::copyFrom(str_val_default));
        LOG_INFO(log, "Step 7: table_size: {}", region->getRegionTableSize());
        ASSERT_EQ(memory.flushLocalAndGetKVStoreMemory() - baseline, str_key.dataSize() + str_val_default.size());
        {
            // check that Region 7001, 7002, 7003 should share the same table_ctx
            auto region_1 = kvs.getRegion(pre_handle_region_id_1);
            auto region_2 = kvs.getRegion(pre_handle_region_id_2);
            auto region_3 = kvs.getRegion(region_id_3);
            auto region_tbl_size = region_1->getRegionTableSize();
            ASSERT_EQ(region_tbl_size, region_2->getRegionTableSize());
            ASSERT_EQ(region_tbl_size, region_3->getRegionTableSize());
        }
    }
}
CATCH

#if USE_JEMALLOC // following tests depends on jemalloc
TEST(FFIJemallocTest, JemallocThread)
try
{
    std::thread t2([&]() {
        char * a = new char[888888];
        std::thread t1([&]() {
            auto [allocated, deallocated] = JointThreadInfoJeallocMap::getPtrs();
            ASSERT_TRUE(allocated != nullptr);
            ASSERT_EQ(*allocated, 0);
            ASSERT_TRUE(deallocated != nullptr);
            ASSERT_EQ(*deallocated, 0);
        });
        t1.join();
        auto [allocated, deallocated] = JointThreadInfoJeallocMap::getPtrs();
        ASSERT_TRUE(allocated != nullptr);
        ASSERT_GE(*allocated, 888888);
        ASSERT_TRUE(deallocated != nullptr);
        delete[] a;
    });
    t2.join();

    std::thread t3([&]() {
        // Will not cover mmap memory.
        auto [allocated, deallocated] = JointThreadInfoJeallocMap::getPtrs();
        char * a = new char[120];
        void * buf = mmap(nullptr, 6000, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        ASSERT_LT(*allocated, 6000);
        munmap(buf, 0);
        delete[] a;
    });
    t3.join();
}
CATCH

TEST_F(RegionKVStoreTest, StorageBgPool)
try
{
    using namespace std::chrono_literals;
    auto & ctx = TiFlashTestEnv::getGlobalContext();
    auto & pool = ctx.getBackgroundPool();
    const auto size = TiFlashTestEnv::DEFAULT_BG_POOL_SIZE;
    std::atomic_bool b = false;

    JointThreadInfoJeallocMap & jm = *ctx.getJointThreadInfoJeallocMap();

    size_t original_size
        = TiFlashMetrics::instance().getStorageThreadMemory(TiFlashMetrics::MemoryAllocType::Alloc, "bg");

    auto t = pool.addTask(
        [&]() {
            auto * x = new int[1000];
            LOG_INFO(Logger::get(), "allocated");
            while (!b.load())
            {
                std::this_thread::sleep_for(1500ms);
            }
            delete[] x;
            LOG_INFO(Logger::get(), "released");
            return false;
        },
        false,
        5 * 60 * 1000);
    std::this_thread::sleep_for(500ms);

    jm.recordThreadAllocInfo();

    LOG_INFO(DB::Logger::get(), "bg pool size={}", size);
    UInt64 r = TiFlashMetrics::instance().getStorageThreadMemory(TiFlashMetrics::MemoryAllocType::Alloc, "bg");
    ASSERT_GE(r, original_size + sizeof(int) * 1000);
    jm.accessStorageMap([size](const JointThreadInfoJeallocMap::AllocMap & m) {
        // There are some other bg thread pools
        ASSERT_GE(m.size(), size) << m.size();
    });
    jm.accessProxyMap([](const JointThreadInfoJeallocMap::AllocMap & m) { ASSERT_EQ(m.size(), 0); });

    b.store(true);

    ctx.getBackgroundPool().removeTask(t);
}
CATCH
#endif
} // namespace DB::tests
