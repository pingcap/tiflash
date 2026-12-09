// Copyright 2026 PingCAP, Inc.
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

#include <Storages/KVStore/FFI/ColumnFamily.h>
#include <Storages/KVStore/KVStorePayloadDeltaBatcher.h>
#include <Storages/KVStore/MultiRaft/RegionData.h>
#include <Storages/KVStore/TiKVHelpers/TiKVRecordFormat.h>
#include <TestUtils/TiFlashTestBasic.h>

#include <thread>

namespace DB::tests
{
class ScopedKVStoreMemoryTracker
{
public:
    ScopedKVStoreMemoryTracker()
        : previous_root(switchRoot(root))
    {}

    ~ScopedKVStoreMemoryTracker()
    {
        switchRoot(previous_root);
        root->reset();
    }

    // Workers must exit before the test root is reset.
    void bindWorkerThread() const { switchRoot(root); }
    Int64 get() const { return root->get(); }

    Int64 flush() const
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

TEST(KVStorePayloadDeltaBatcherTest, FlushesAtSignedThreshold)
{
    const ScopedKVStoreMemoryTracker memory;
    constexpr size_t threshold = KVStorePayloadDeltaBatcher::payload_report_threshold;

    RegionData::reportAlloc(threshold - 1);
    EXPECT_EQ(memory.get(), 0);
    RegionData::reportDelta(threshold - 1, threshold);
    EXPECT_EQ(memory.get(), threshold);
    RegionData::reportDelta(threshold, 1);
    EXPECT_EQ(memory.get(), threshold);
    RegionData::reportDealloc(1);
    EXPECT_EQ(memory.get(), 0);
}

TEST(KVStorePayloadDeltaBatcherTest, ReconcilesReleaseFlushedBeforeAllocation)
{
    const ScopedKVStoreMemoryTracker memory;
    constexpr size_t bytes = 4096;

    RegionData::reportAlloc(bytes);
    EXPECT_EQ(memory.get(), 0);
    std::thread([&] {
        memory.bindWorkerThread();
        RegionData::reportDealloc(bytes);
    }).join();
    EXPECT_EQ(memory.get(), -static_cast<Int64>(bytes));
    EXPECT_EQ(memory.flush(), 0);
}

TEST(KVStorePayloadDeltaBatcherTest, ChargesMergeCopiesAndTransfersAssignedPayload)
{
    const ScopedKVStoreMemoryTracker memory;
    const auto cf = ColumnFamilyType::Default;
    const auto source_key = RecordKVFormat::genKey(1, 1, 1);
    const auto destination_key = RecordKVFormat::genKey(1, 2, 1);

    RegionData source;
    RegionData destination;
    source.insert(cf, TiKVKey::copyFrom(source_key), TiKVValue::copyFrom(std::string("source")));
    destination.insert(cf, TiKVKey::copyFrom(destination_key), TiKVValue::copyFrom(std::string("destination")));
    const auto source_size = source.dataSize();
    const auto destination_size = destination.dataSize();
    EXPECT_EQ(memory.flush(), source_size + destination_size);

    destination.mergeFrom(source);
    EXPECT_EQ(destination.dataSize(), source_size + destination_size);
    EXPECT_EQ(memory.flush(), 2 * source_size + destination_size);

    destination.assignRegionData(std::move(source));
    EXPECT_EQ(destination.dataSize(), source_size);
    EXPECT_EQ(source.dataSize(), 0);
    EXPECT_EQ(memory.flush(), source_size);

    destination.remove(cf, source_key);
    EXPECT_EQ(memory.flush(), 0);
}
} // namespace DB::tests
