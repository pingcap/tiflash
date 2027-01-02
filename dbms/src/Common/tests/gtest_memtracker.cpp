// Copyright 2023 PingCAP, Inc.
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

#include <Common/MemoryTracker.h>
#include <Common/TiFlashException.h>
#include <Common/TiFlashMetrics.h>
#include <TestUtils/TiFlashTestBasic.h>

namespace DB::tests
{
namespace
{
class MemTrackerTest : public ::testing::Test
{
};

TEST_F(MemTrackerTest, ColumnarRssAdmission)
{
    ColumnarRssAdmission admission;
    admission.update(200, 0);
    ASSERT_FALSE(admission.isBlocked());

    admission.configure(100, 10);
    admission.update(150, 40);
    ASSERT_FALSE(admission.isBlocked());
    admission.update(151, 40);
    ASSERT_TRUE(admission.isBlocked());
    try
    {
        admission.check("MPP preprocessing");
        FAIL() << "expected memory limit error";
    }
    catch (const TiFlashException & error)
    {
        EXPECT_EQ(Errors::Coprocessor::MemoryLimitExceeded.standardName(), error.getError().standardName());
        EXPECT_NE(String::npos, error.message().find("MPP preprocessing"));
    }

    admission.update(145, 40);
    ASSERT_TRUE(admission.isBlocked());
    admission.update(140, 40);
    ASSERT_NO_THROW(admission.check("columnar block read"));
    admission.update(20, 40);
    ASSERT_FALSE(admission.isBlocked());
}

TEST_F(MemTrackerTest, ColumnarRssAdmissionReload)
{
    constexpr UInt64 GiB = 1024ULL * 1024 * 1024;
    ColumnarRssAdmission admission;
    admission.configure(40 * GiB, 1 * GiB);
    admission.update(45 * GiB, 0);
    ASSERT_TRUE(admission.isBlocked());
    EXPECT_THROW(admission.check("MPP preprocessing"), TiFlashException);

    // Raising the limit above steady effective RSS admits work on the next sample.
    admission.configure(50 * GiB, 1 * GiB);
    admission.update(45 * GiB, 0);
    ASSERT_FALSE(admission.isBlocked());
    EXPECT_NO_THROW(admission.check("MPP preprocessing"));

    // Disabling admission clears an active block even while RSS stays constant.
    admission.configure(40 * GiB, 1 * GiB);
    admission.update(45 * GiB, 0);
    ASSERT_TRUE(admission.isBlocked());
    admission.configure(0, 1 * GiB);
    ASSERT_FALSE(admission.isBlocked());
    admission.update(45 * GiB, 0);
    ASSERT_FALSE(admission.isBlocked());
    EXPECT_NO_THROW(admission.check("MPP preprocessing"));

    // Re-enabling admission enforces the new limit on the next sample.
    admission.configure(40 * GiB, 1 * GiB);
    admission.update(45 * GiB, 0);
    ASSERT_TRUE(admission.isBlocked());
    EXPECT_THROW(admission.check("MPP preprocessing"), TiFlashException);
}

TEST_F(MemTrackerTest, ColumnarRssAdmissionIncompleteSample)
{
    ColumnarRssAdmission admission;
    admission.configure(100, 10);

    // Positive total RSS with missing RssFile must not close admission.
    admission.update(151, std::nullopt);
    ASSERT_FALSE(admission.isBlocked());
    EXPECT_NO_THROW(admission.check("MPP preprocessing"));

    // The same total RSS with a measured zero RssFile closes admission.
    admission.update(151, 0);
    ASSERT_TRUE(admission.isBlocked());
    EXPECT_THROW(admission.check("MPP preprocessing"), TiFlashException);

    // Zero total RSS samples are ignored and do not falsely clear the block.
    admission.update(0, 0);
    ASSERT_TRUE(admission.isBlocked());

    // A complete recovery sample re-opens admission.
    admission.update(140, 40);
    ASSERT_FALSE(admission.isBlocked());
    EXPECT_NO_THROW(admission.check("MPP preprocessing"));
}

TEST_F(MemTrackerTest, testBasic)
try
{
    auto mem_tracker = MemoryTracker::create();
    mem_tracker->alloc(1024);
    ASSERT_EQ(1024, mem_tracker->get());
    mem_tracker->free(1024);
    ASSERT_EQ(0, mem_tracker->get());
}
CATCH

TEST_F(MemTrackerTest, testRootAndChild)
try
{
    auto root_mem_tracker = MemoryTracker::create();
    auto child_mem_tracker = MemoryTracker::create(512, root_mem_tracker.get());
    // alloc 500
    child_mem_tracker->alloc(500);
    ASSERT_EQ(500, child_mem_tracker->get());
    ASSERT_EQ(500, root_mem_tracker->get());

    // alloc 256 base on 500
    bool has_err = false;
    try
    {
        child_mem_tracker->alloc(256); //500 + 256 > limit(512)
    }
    catch (...)
    {
        has_err = true;
    }
    ASSERT_TRUE(has_err);
    ASSERT_EQ(500, child_mem_tracker->get());
    ASSERT_EQ(500, root_mem_tracker->get());

    //free 500
    child_mem_tracker->free(500);
    ASSERT_EQ(0, child_mem_tracker->get());
    ASSERT_EQ(0, root_mem_tracker->get());
}
CATCH

TEST_F(MemTrackerTest, testRootAndMultipleChild)
try
{
    auto root = MemoryTracker::create(512); // limit 512
    auto child1 = MemoryTracker::create(512, root.get()); // limit 512
    auto child2 = MemoryTracker::create(512, root.get()); // limit 512
    // alloc 500 on child1
    child1->alloc(500);
    ASSERT_EQ(500, child1->get());
    ASSERT_EQ(0, child2->get());
    ASSERT_EQ(500, root->get());


    // alloc 500 on child2, should fail
    bool has_err = false;
    try
    {
        child2->alloc(500); // root will throw error because of "out of quota"
    }
    catch (...)
    {
        has_err = true;
    }
    ASSERT_TRUE(has_err);
    ASSERT_TRUE(DB::GET_METRIC(tiflash_memory_exceed_quota_count).Value() > 0);
    ASSERT_EQ(500, child1->get());
    ASSERT_EQ(0, child2->get());
    ASSERT_EQ(500, root->get());

    // alloc 10 on child2
    child2->alloc(10);
    ASSERT_EQ(500, child1->get());
    ASSERT_EQ(10, child2->get());
    ASSERT_EQ(510, root->get());

    // free 500 on child1
    child1->free(500);
    ASSERT_EQ(0, child1->get());
    ASSERT_EQ(10, child2->get());
    ASSERT_EQ(10, root->get());

    // free 10 on child2
    child2->free(10);
    ASSERT_EQ(0, child1->get());
    ASSERT_EQ(0, child2->get());
    ASSERT_EQ(0, root->get());
}
CATCH


} // namespace
} // namespace DB::tests
