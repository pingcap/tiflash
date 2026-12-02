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

#include <Common/config.h>
#if ENABLE_NEXT_GEN_COLUMNAR

#include <Common/MemoryTracker.h>
#include <Common/TiFlashException.h>
#include <Storages/StorageDisaggregatedColumnar.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>

namespace DB::ErrorCodes
{
extern const int COLUMNAR_SNAPSHOT_ERROR;
}

namespace DB::tests
{
TEST(ColumnarRssAdmissionTest, PrefetchRechecksAdmissionAfterBackoff)
{
    auto admission = std::make_shared<ColumnarRssAdmission>();
    admission->configure(100, 10);
    auto creations = std::make_shared<std::atomic<size_t>>(0);
    auto create_reader = [admission, creations]() -> ColumnarReaderPtr {
        if (++*creations == 1)
        {
            admission->update(111, 0);
            throw Exception(ErrorCodes::COLUMNAR_SNAPSHOT_ERROR, "retry reader creation");
        }
        return {};
    };
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(*admission, create_reader);
    ASSERT_TRUE(pool->tryAcquireReaderWork().has_value());
    auto work = pool->tryAcquireReaderWork().value();
    {
        std::unique_lock lock(work->mutex);
        ASSERT_TRUE(work->cv.wait_for(lock, std::chrono::seconds(3), [&] {
            return work->state != RNColumnarReaderMaterializeState::Creating;
        }));
        ASSERT_EQ(work->state, RNColumnarReaderMaterializeState::NotStarted);
        ASSERT_EQ(work->exception, nullptr);
        ASSERT_FALSE(work->reader.has_value());
    }
    ASSERT_EQ(creations->load(), 1);
    admission->update(100, 0);
    EXPECT_NO_THROW(pool->getOrCreateReader(work));
    EXPECT_EQ(creations->load(), 2);
    EXPECT_EQ(work->state, RNColumnarReaderMaterializeState::Consumed);
}

TEST(ColumnarRssAdmissionTest, PrefetchDefersUntilRecovery)
{
    ColumnarRssAdmission admission;
    admission.configure(100, 10);
    admission.update(111, 0);
    size_t creations = 0;
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(admission, [&]() -> ColumnarReaderPtr {
        ++creations;
        return {};
    });
    ASSERT_TRUE(pool->tryAcquireReaderWork().has_value());
    auto work = pool->tryAcquireReaderWork().value();
    EXPECT_EQ(work->state, RNColumnarReaderMaterializeState::NotStarted);
    EXPECT_EQ(work->exception, nullptr);
    EXPECT_EQ(creations, 0);
    admission.update(100, 0);
    EXPECT_NO_THROW(pool->getOrCreateReader(work));
    EXPECT_EQ(creations, 1);
    EXPECT_EQ(work->state, RNColumnarReaderMaterializeState::Consumed);
}

TEST(ColumnarRssAdmissionTest, OnDemandRejectsUnderPressure)
{
    ColumnarRssAdmission admission;
    admission.configure(100, 10);
    admission.update(111, 0);
    size_t creations = 0;
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(admission, [&]() -> ColumnarReaderPtr {
        ++creations;
        return {};
    });
    auto work = pool->tryAcquireReaderWork().value();
    EXPECT_THROW(pool->getOrCreateReader(work), TiFlashException);
    EXPECT_EQ(creations, 0);
    EXPECT_EQ(work->state, RNColumnarReaderMaterializeState::Failed);
}
} // namespace DB::tests

#endif
