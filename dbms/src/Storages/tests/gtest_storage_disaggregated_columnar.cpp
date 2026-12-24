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
#include <Common/SyncPoint/SyncPoint.h>
#include <Common/TiFlashException.h>
#include <DataStreams/LimitBlockInputStream.h>
#include <DataStreams/UnionBlockInputStream.h>
#include <DataTypes/DataTypeDecimal.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Pipeline/Schedule/Tasks/Task.h>
#include <Interpreters/Context.h>
#include <Storages/DeltaMerge/DeltaMergeDefines.h>
#include <Storages/MutableSupport.h>
#include <Storages/StorageDisaggregatedColumnar.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>

namespace DB::ErrorCodes
{
extern const int COLUMNAR_SNAPSHOT_ERROR;
}

namespace DB::tests
{
namespace
{
DM::ColumnDefines makeColumnDefines()
{
    DM::ColumnDefines columns;
    columns.emplace_back(1, "s", std::make_shared<DataTypeString>(), Field{});
    columns.emplace_back(2, "ns", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()), Field{});
    columns.emplace_back(3, "i", std::make_shared<DataTypeInt64>(), Field{});
    columns.emplace_back(4, "d", std::make_shared<DataTypeDecimal256>(), Field{});
    return columns;
}

} // namespace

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
    PipelineExecutorContext context;
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(context, *admission, create_reader);
    ASSERT_TRUE(pool->tryAcquireReaderWork().has_value());
    context.wait();
    auto work = pool->tryAcquireReaderWork().value();
    ASSERT_EQ(work->state, RNColumnarReaderMaterializeState::NotStarted);
    ASSERT_EQ(work->exception, nullptr);
    ASSERT_FALSE(work->reader.has_value());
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
    PipelineExecutorContext context;
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(context, admission, [&]() -> ColumnarReaderPtr {
        ++creations;
        return {};
    });
    ASSERT_TRUE(pool->tryAcquireReaderWork().has_value());
    context.wait();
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
    PipelineExecutorContext context;
    auto pool = RNColumnarReadTask::createForRssAdmissionTest(context, admission, [&]() -> ColumnarReaderPtr {
        ++creations;
        return {};
    });
    auto work = pool->tryAcquireReaderWork().value();
    context.wait();
    EXPECT_THROW(pool->getOrCreateReader(work), TiFlashException);
    EXPECT_EQ(creations, 0);
    EXPECT_EQ(work->state, RNColumnarReaderMaterializeState::Failed);
}

TEST(ColumnarCancellationTest, SuccessfulLimitCancelsConcurrentRead)
{
    auto context = TiFlashTestEnv::getContext();
    DM::ColumnDefines columns;
    columns.emplace_back(1, "i", std::make_shared<DataTypeInt64>(), Field{});
    auto cancellation = std::make_shared<ColumnarCancellation>();
    auto pool = RNColumnarReadTask::createForCancellationTest(cancellation);
    std::promise<void> entered;
    auto entered_future = entered.get_future().share();
    std::promise<void> release;
    auto release_future = release.get_future().share();
    class PausedColumnarStream : public RNColumnarInputStream
    {
    public:
        PausedColumnarStream(const Options & options, std::promise<void> & entered_, std::shared_future<void> release_)
            : RNColumnarInputStream(options)
            , entered(entered_)
            , release(std::move(release_))
        {}
        Block read(FilterPtr & filter, bool return_filter) override
        {
            entered.set_value();
            release.wait();
            return RNColumnarInputStream::read(filter, return_filter);
        }
        std::promise<void> & entered;
        std::shared_future<void> release;
    };
    const String executor_id = "columnar_review_limit";
    RNColumnarInputStream::Options options{
        *context,
        Logger::get("columnar_review"),
        pool,
        nullptr,
        columns,
        MutSup::invalid_col_id,
        1,
        executor_id};
    auto paused = std::make_shared<PausedColumnarStream>(options, entered, release_future);
    class OneBlockStream : public IProfilingBlockInputStream
    {
    public:
        OneBlockStream(Block header_, std::shared_future<void> entered_)
            : header(std::move(header_))
            , entered(std::move(entered_))
        {}
        String getName() const override { return "OneBlock"; }
        Block getHeader() const override { return header; }
        Block readImpl() override
        {
            if (done)
                return {};
            done = true;
            entered.wait();
            auto output = header.cloneEmpty();
            for (auto & column : output)
                column.column->assumeMutable()->insert(Field(Int64(1)));
            return output;
        }
        Block header;
        std::shared_future<void> entered;
        bool done = false;
    };
    auto ready = std::make_shared<OneBlockStream>(paused->getHeader(), entered_future);
    auto union_stream = std::make_shared<UnionBlockInputStream<StreamUnionMode::Basic>>(
        BlockInputStreams{ready, paused},
        BlockInputStreams{},
        2,
        0,
        "columnar_review");
    auto limit = std::make_shared<LimitBlockInputStream>(union_stream, 1, 0, "columnar_review");
    limit->readPrefix();
    EXPECT_EQ(limit->read().rows(), 1);
    EXPECT_FALSE(limit->read());
    release.set_value();
    EXPECT_NO_THROW(limit->readSuffix());
}

#ifdef FIU_ENABLE
TEST(ColumnarCancellationTest, SoftCancelInFlightReadPreservesQueryCancellation)
{
    for (const String mode : {"soft", "kill", "query", "context"})
    {
        SCOPED_TRACE(mode);
        auto context = TiFlashTestEnv::getContext();
        auto source = std::make_shared<CancellationSource>();
        context->setCancellationSource(source);
        auto cancellation = std::make_shared<ColumnarCancellation>();
        auto pool = RNColumnarReadTask::createForCancellationTest(cancellation);
        auto columns = makeColumnDefines();
        const String executor_id = "columnar_cancel_stream";
        RNColumnarInputStream stream(
            {*context, Logger::get(executor_id), pool, nullptr, columns, MutSup::invalid_col_id, 1, executor_id});
        auto sync = SyncPointCtl::enableInScope("columnar_stream_read");
        auto read = std::async(std::launch::async, [&] {
            try
            {
                FilterPtr filter;
                EXPECT_FALSE(stream.read(filter, false));
                return 0;
            }
            catch (const Exception & e)
            {
                return e.code();
            }
        });
        sync.waitAndPause();
        stream.cancel(false);
        if (mode == "kill")
            stream.cancel(true);
        else if (mode == "query")
            cancellation->cancel();
        else if (mode == "context")
            source->cancel();
        sync.next();
        EXPECT_EQ(read.get(), mode == "soft" ? 0 : ErrorCodes::QUERY_WAS_CANCELLED);
        EXPECT_EQ(cancellation->isCancelled(), mode == "query");
    }
}

TEST(ColumnarCancellationTest, CancelExecutingMaterializationDrainsExecutor)
{
    class MaterializeTask : public Task
    {
    public:
        MaterializeTask(PipelineExecutorContext & context, RNColumnarReadTaskPtr pool_, RNColumnarReaderWorkPtr work_)
            : Task(context, "columnar_cancel_test", ExecTaskStatus::IO_IN)
            , pool(std::move(pool_))
            , work(std::move(work_))
        {
            describeOperators("RNColumnarSourceOp");
        }
        ExecTaskStatus executeImpl() override { return ExecTaskStatus::IO_IN; }
        ExecTaskStatus executeIOImpl() override
        {
            pool->getOrCreateReader(work);
            return ExecTaskStatus::FINISHED;
        }
        RNColumnarReadTaskPtr pool;
        RNColumnarReaderWorkPtr work;
    };

    PipelineExecutorContext context;
    auto cancellation = std::make_shared<ColumnarCancellation>();
    context.addCancellationCallback([cancellation] { cancellation->cancel(); });
    auto pool = RNColumnarReadTask::createForCancellationTest(cancellation);
    auto work = std::make_shared<RNColumnarReaderWork>(RNColumnarReaderPlan{1, 1, 1, {}});
    work->state = RNColumnarReaderMaterializeState::Creating;
    auto sync = SyncPointCtl::enableInScope("columnar_reader_wait");
    std::promise<void> finished;
    auto result = finished.get_future();
    auto task = std::make_unique<MaterializeTask>(context, pool, work);
    std::thread worker([task = std::move(task), &finished]() mutable {
        EXPECT_EQ(task->executeIO(), ExecTaskStatus::ERROR);
        task->finalize();
        task.reset();
        finished.set_value();
    });
    sync.waitAndPause();
    auto dump = context.dumpActiveTasks();
    EXPECT_NE(dump.find("status=IO_IN"), String::npos);
    EXPECT_NE(dump.find("operators=RNColumnarSourceOp"), String::npos);
    context.cancel();
    sync.next();
    // No materializer notification is needed for cancellation to wake the waiter.
    EXPECT_EQ(result.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    // Always release a broken implementation so a regression fails instead of hanging CI.
    {
        std::lock_guard lock(work->mutex);
        work->exception = std::make_exception_ptr(Exception("test cleanup"));
        work->state = RNColumnarReaderMaterializeState::Failed;
    }
    work->cv.notify_all();
    worker.join();
    context.waitFor(std::chrono::seconds(1));
    EXPECT_NE(context.dumpActiveTasks().find("active_ref_count=0 tasks=0"), String::npos);
}

TEST(ColumnarCancellationTest, PrefetchRetainsExecutorUntilItStops)
{
    for (bool cancel_query : {true, false})
    {
        SCOPED_TRACE(cancel_query);
        PipelineExecutorContext context;
        auto cancellation = std::make_shared<ColumnarCancellation>();
        context.addCancellationCallback([cancellation] { cancellation->cancel(); });
        auto pool = RNColumnarReadTask::createForCancellationTest(cancellation, &context);
        std::weak_ptr<RNColumnarReadTask> weak_pool = pool;
        auto sync = SyncPointCtl::enableInScope("columnar_reader_create");
        // Claiming the first reader starts prefetch of the second.
        auto work = pool->tryAcquireReaderWork();
        EXPECT_TRUE(work.has_value());
        sync.waitAndPause();
        auto pool_for_finish = pool;
        pool.reset();
        if (cancel_query)
            context.cancel();
        else
            pool_for_finish->finishSource();
        pool_for_finish.reset();
        auto drained = std::async(std::launch::async, [&] { context.wait(); });
        EXPECT_EQ(drained.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
        EXPECT_FALSE(weak_pool.expired());
        sync.next();
        EXPECT_EQ(drained.wait_for(std::chrono::seconds(3)), std::future_status::ready);
        drained.get();
        EXPECT_TRUE(weak_pool.expired());
        EXPECT_NE(context.dumpActiveTasks().find("active_ref_count=0"), String::npos);
    }
}
#endif
} // namespace DB::tests

#endif
