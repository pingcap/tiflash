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
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Coprocessor/FilterConditions.h>
#include <Flash/Coprocessor/GenSchemaAndColumn.h>
#include <Flash/Coprocessor/TiDBTableScan.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Storages/StorageDisaggregatedColumnar.h>
#include <TestUtils/FunctionTestUtils.h>

namespace DB::tests
{
namespace
{
tipb::Expr columnRef(Int64 offset, TiDB::TP type, int fsp = 6)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ColumnRef);
    WriteBufferFromOwnString buffer;
    encodeDAGInt64(offset, buffer);
    expr.set_val(buffer.releaseStr());
    expr.mutable_field_type()->set_tp(type);
    expr.mutable_field_type()->set_decimal(fsp);
    return expr;
}

tipb::Expr scalar(tipb::ScalarFuncSig sig, std::initializer_list<tipb::Expr> children)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ScalarFunc);
    expr.set_sig(sig);
    expr.mutable_field_type()->set_tp(TiDB::TypeLongLong);
    for (const auto & child : children)
        *expr.add_children() = child;
    return expr;
}

tipb::Expr durationLiteral(Int64 nanos, int fsp)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::MysqlDuration);
    WriteBufferFromOwnString buffer;
    encodeDAGInt64(nanos, buffer);
    expr.set_val(buffer.releaseStr());
    auto * field_type = expr.mutable_field_type();
    field_type->set_tp(TiDB::TypeTime);
    field_type->set_decimal(fsp);
    field_type->set_flag(TiDB::ColumnFlagNotNull);
    return expr;
}

tipb::ColumnInfo scanColumn(ColumnID id, TiDB::TP type, int fsp = 6, UInt32 flag = 0)
{
    tipb::ColumnInfo column;
    column.set_column_id(id);
    column.set_tp(type);
    column.set_decimal(fsp);
    if (flag != 0)
        column.set_flag(flag);
    return column;
}

ColumnWithTypeAndName atScanOffset(ColumnWithTypeAndName column, Int32 offset)
{
    column.name = genNameForExchangeReceiver(offset);
    // Intentionally no useful ID: projection identity comes from the scan-offset name.
    column.column_id = 0;
    return column;
}
} // namespace

class ColumnarLateMaterializationTest : public FunctionTest
{
protected:
    void SetUp() override
    {
        FunctionTest::SetUp();
        context->getDAGContext()->log = Logger::get();
    }

    static tipb::Executor tableScan(std::initializer_list<tipb::ColumnInfo> columns, bool partition = false)
    {
        tipb::Executor executor;
        executor.set_tp(partition ? tipb::TypePartitionTableScan : tipb::TypeTableScan);
        auto * scan_columns = partition ? executor.mutable_partition_table_scan()->mutable_columns()
                                        : executor.mutable_tbl_scan()->mutable_columns();
        if (partition)
            executor.mutable_partition_table_scan()->set_table_id(42);
        else
        {
            executor.mutable_tbl_scan()->set_table_id(42);
            executor.mutable_tbl_scan()->set_keep_order(false);
        }
        for (const auto & column : columns)
            *scan_columns->Add() = column;
        return executor;
    }

    static void pushFilter(tipb::Executor & executor, const tipb::Expr & predicate)
    {
        auto * filters = executor.tp() == tipb::TypePartitionTableScan
            ? executor.mutable_partition_table_scan()->mutable_pushed_down_filter_conditions()
            : executor.mutable_tbl_scan()->mutable_pushed_down_filter_conditions();
        *filters->Add() = predicate;
    }

    RNColumnarReadTaskPtr buildTask(
        const tipb::Executor & executor,
        const google::protobuf::RepeatedPtrField<tipb::Expr> & selection = {})
    {
        TiDBTableScan scan(&executor, "scan", *context->getDAGContext());
        return RNColumnarReadTask::createForFilterTest(
            *context,
            scan,
            FilterConditions(selection.empty() ? "" : "selection", selection));
    }

    static void checkSelection(FilterTransformAction & action, const Block & raw, const std::vector<UInt8> & expected)
    {
        MutableColumns snapshot;
        for (const auto & column : raw)
            snapshot.push_back(column.column->cloneResized(raw.rows()));
        const auto original = raw.cloneWithColumns(std::move(snapshot));
        Block evaluation = raw;
        FilterPtr filter = nullptr;
        bool selected = !action.alwaysFalse();
        if (selected)
            selected = action.transform(evaluation, filter, true) && evaluation && evaluation.rows() != 0;
        std::vector<UInt8> actual(raw.rows(), selected ? 1 : 0);
        if (selected && filter)
            actual.assign(filter->begin(), filter->end());
        EXPECT_EQ(actual, expected);
        // The reader must select raw UTC/nanosecond columns, NOT the cast evaluation block.
        for (size_t i = 0; i < raw.columns(); ++i)
            ASSERT_COLUMN_EQ(original.getByPosition(i), raw.getByPosition(i));
    }
};

TEST_F(ColumnarLateMaterializationTest, TimestampSessionTimeAndCombinedConditions)
try
{
    struct Case
    {
        String zone;
        Int64 offset;
        MyDateTime utc;
    };
    for (const auto & test : {
             Case{"UTC", 0, {2026, 3, 2, 0, 0, 0, 0}},
             Case{"Asia/Singapore", 28800, {2026, 3, 1, 16, 0, 0, 0}},
             Case{"America/New_York", -18000, {2026, 3, 2, 5, 0, 0, 0}},
             Case{"", 28800, {2026, 3, 1, 16, 0, 0, 0}},
             Case{"", -19800, {2026, 3, 2, 5, 30, 0, 0}},
         })
    {
        SCOPED_TRACE(fmt::format("zone={} offset={}", test.zone, test.offset));
        if (test.zone.empty())
            context->getTimezoneInfo().resetByTimezoneOffset(test.offset);
        else
            context->getTimezoneInfo().resetByTimezoneName(test.zone);
        for (bool partition : {false, true})
        {
            SCOPED_TRACE(partition);
            auto executor = tableScan(
                {scanColumn(9, TiDB::TypeLongLong),
                 scanColumn(10, TiDB::TypeTimestamp),
                 scanColumn(11, TiDB::TypeDatetime)},
                partition);
            const auto local = MyDateTime(2026, 3, 2, 0, 0, 0, 0).toPackedUInt();
            const auto utc = test.utc.toPackedUInt();
            google::protobuf::RepeatedPtrField<tipb::Expr> selection;
            *selection.Add()
                = scalar(tipb::GETime, {columnRef(1, TiDB::TypeTimestamp), constructDateTimeLiteralTiExpr(local + 1)});
            pushFilter(
                executor,
                scalar(tipb::LTTime, {columnRef(1, TiDB::TypeTimestamp), constructDateTimeLiteralTiExpr(local + 3)}));
            pushFilter(
                executor,
                scalar(tipb::EQTime, {columnRef(1, TiDB::TypeTimestamp), columnRef(2, TiDB::TypeDatetime)}));
            const auto original_scan = executor.SerializeAsString();
            const auto original_selection = selection[0].SerializeAsString();
            auto task = buildTask(executor, selection);
            ASSERT_TRUE(task->isLateMaterializationFilterEligible());
            EXPECT_EQ(task->getExactFilterColumnIDs(), (std::unordered_set<ColumnID>{10, 11}));
            // Omit scan offset 0 and reverse the temporal columns. DATETIME must not be shifted.
            Block raw{
                atScanOffset(
                    createColumn<Nullable<MyDateTime>>(
                        std::make_tuple(6),
                        {local, local + 1, local + 2, local + 3, {}, 0, local + 2}),
                    2),
                atScanOffset(
                    createColumn<Nullable<MyDateTime>>(
                        std::make_tuple(6),
                        {utc, utc + 1, utc + 2, utc + 3, {}, 0, utc + 1}),
                    1)};
            auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
            for (int batch = 0; batch < 2; ++batch)
                checkSelection(*action, raw, {0, 1, 1, 0, 0, 0, 0});
            EXPECT_EQ(executor.SerializeAsString(), original_scan);
            EXPECT_EQ(selection[0].SerializeAsString(), original_selection);
        }
    }
}
CATCH

TEST_F(ColumnarLateMaterializationTest, TimestampDSTFoldAndGap)
try
{
    context->getTimezoneInfo().resetByTimezoneName("America/New_York");
    auto executor = tableScan({scanColumn(10, TiDB::TypeTimestamp)});
    pushFilter(
        executor,
        scalar(
            tipb::EQTime,
            {columnRef(0, TiDB::TypeTimestamp),
             constructDateTimeLiteralTiExpr(MyDateTime(2024, 11, 3, 1, 30, 0, 123456).toPackedUInt())}));
    Block fold{atScanOffset(
        createDateTimeColumn(
            {MyDateTime(2024, 11, 3, 5, 30, 0, 123456),
             MyDateTime(2024, 11, 3, 6, 30, 0, 123456),
             MyDateTime(2024, 11, 3, 7, 30, 0, 123456),
             {}},
            6),
        0)};
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    auto action = task->buildLateMaterializationFilterAction(fold.cloneEmpty());
    checkSelection(*action, fold, {1, 1, 0, 0});

    executor.mutable_tbl_scan()->clear_pushed_down_filter_conditions();
    pushFilter(
        executor,
        scalar(
            tipb::GTTime,
            {columnRef(0, TiDB::TypeTimestamp),
             constructDateTimeLiteralTiExpr(MyDateTime(2024, 3, 10, 2, 30, 0, 0).toPackedUInt())}));
    Block gap{atScanOffset(
        createDateTimeColumn({MyDateTime(2024, 3, 10, 6, 59, 59, 0), MyDateTime(2024, 3, 10, 7, 0, 0, 0), {}}, 6),
        0)};
    task = buildTask(executor);
    action = task->buildLateMaterializationFilterAction(gap.cloneEmpty());
    checkSelection(*action, gap, {0, 1, 0});
}
CATCH

TEST_F(ColumnarLateMaterializationTest, TimestampLiteralUsesSessionConversionWithNonNullableStorage)
try
{
    context->getTimezoneInfo().resetByTimezoneOffset(28800);
    auto executor = tableScan({scanColumn(10, TiDB::TypeTimestamp, 6, TiDB::ColumnFlagNotNull)});
    const MyDateTime utc(2026, 3, 1, 16, 0, 0, 123456);
    auto literal = constructDateTimeLiteralTiExpr(utc.toPackedUInt());
    // TiDB encodes TIMESTAMP literals in UTC, unlike DATETIME literals in session time.
    literal.mutable_field_type()->set_tp(TiDB::TypeTimestamp);
    pushFilter(executor, scalar(tipb::EQTime, {columnRef(0, TiDB::TypeTimestamp), literal}));
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    Block raw{atScanOffset(createDateTimeColumn<false>({utc, MyDateTime(2026, 3, 2, 0, 0, 0, 123456)}, 6), 0)};
    auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
    checkSelection(*action, raw, {1, 0});
}
CATCH

TEST_F(ColumnarLateMaterializationTest, DurationPrecisionNullsAndBatchReuse)
try
{
    constexpr Int64 hour_ns = 3600LL * 1000000000;
    for (int fsp : {0, 4, 6})
    {
        SCOPED_TRACE(fsp);
        const Int64 fraction = fsp == 0 ? 0 : (fsp == 4 ? 123400 : 123456);
        const Int64 value = 25 * hour_ns + fraction * 1000;
        auto executor = tableScan({scanColumn(10, TiDB::TypeTime, fsp)});
        pushFilter(
            executor,
            scalar(
                tipb::EQInt,
                {scalar(tipb::Hour, {columnRef(0, TiDB::TypeTime, fsp)}), constructInt64LiteralTiExpr(25)}));
        google::protobuf::RepeatedPtrField<tipb::Expr> selection;
        *selection.Add() = scalar(
            tipb::EQInt,
            {scalar(tipb::MicroSecond, {columnRef(0, TiDB::TypeTime, fsp)}), constructInt64LiteralTiExpr(fraction)});
        auto task = buildTask(executor, selection);
        ASSERT_TRUE(task->isLateMaterializationFilterEligible());
        Block raw{atScanOffset(createColumn<Nullable<Int64>>({value, -value, value + hour_ns, {}, 0}), 0)};
        auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
        ASSERT_DATATYPE_EQ(
            makeNullable(std::make_shared<DataTypeMyDuration>(fsp)),
            action->getHeader().getByName(genNameForExchangeReceiver(0)).type);
        checkSelection(*action, raw, {1, 1, 0, 0, 0}); // HOUR ignores the sign and is not modulo 24.
        Block all{atScanOffset(createColumn<Nullable<Int64>>({-value, value}), 0)};
        checkSelection(*action, all, {1, 1});
        Block none{atScanOffset(createColumn<Nullable<Int64>>({{}, value + hour_ns}), 0)};
        checkSelection(*action, none, {0, 0});
        EXPECT_EQ(raw.getByPosition(0).type->getName(), "Nullable(Int64)");
    }
}
CATCH

TEST_F(ColumnarLateMaterializationTest, MixedTemporalPredicateAndAliasedColumnMetadata)
try
{
    context->getTimezoneInfo().resetByTimezoneOffset(28800);
    // Two aliases of the same TIME column have different declared computing precisions.
    auto executor = tableScan(
        {scanColumn(10, TiDB::TypeTime, 0), scanColumn(10, TiDB::TypeTime, 6), scanColumn(11, TiDB::TypeTimestamp)});
    pushFilter(
        executor,
        scalar(
            tipb::LogicalAnd,
            {scalar(
                 tipb::LogicalAnd,
                 {scalar(
                      tipb::EQInt,
                      {scalar(tipb::Hour, {columnRef(0, TiDB::TypeTime, 0)}), constructInt64LiteralTiExpr(25)}),
                  scalar(
                      tipb::EQInt,
                      {scalar(tipb::MicroSecond, {columnRef(1, TiDB::TypeTime, 6)}),
                       constructInt64LiteralTiExpr(123456)})}),
             scalar(
                 tipb::GETime,
                 {columnRef(2, TiDB::TypeTimestamp),
                  constructDateTimeLiteralTiExpr(MyDateTime(2026, 3, 2, 0, 0, 0, 0).toPackedUInt())})}));
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    const Int64 duration_fsp0 = 25LL * 3600 * 1000000000;
    const Int64 duration_fsp6 = duration_fsp0 + 123456LL * 1000;
    Block raw{
        atScanOffset(createColumn<Int64>({duration_fsp6, duration_fsp6, duration_fsp6}), 1),
        atScanOffset(
            createDateTimeColumn(
                {MyDateTime(2026, 3, 1, 15, 59, 59, 999999), MyDateTime(2026, 3, 1, 16, 0, 0, 0), {}},
                6),
            2),
        atScanOffset(createColumn<Int64>({duration_fsp0, duration_fsp0, duration_fsp0}), 0)};
    auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(0)).type->getName(), "MyDuration(0)");
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(1)).type->getName(), "MyDuration(6)");
    checkSelection(*action, raw, {0, 1, 0});
}
CATCH

TEST_F(ColumnarLateMaterializationTest, CommitTimestampCastAlongsideDuration)
try
{
    auto executor = tableScan(
        {scanColumn(MutSup::extra_commit_ts_col_id, TiDB::TypeLongLong), scanColumn(10, TiDB::TypeTime, 0)});
    pushFilter(executor, scalar(tipb::GTInt, {columnRef(0, TiDB::TypeLongLong), constructInt64LiteralTiExpr(11)}));
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    Block raw{
        atScanOffset(createColumn<Int64>({0, 0, 0}), 1),
        atScanOffset(createColumn<Nullable<UInt64>>({11, 12, 13}), 0)};
    auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(0)).type->getName(), "Nullable(Int64)");
    // Unreferenced early TIME columns must not be cast in the early filter action.
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(1)).type->getName(), "Int64");
    checkSelection(*action, raw, {0, 1, 1});
    EXPECT_EQ(raw.getByName(genNameForExchangeReceiver(0)).type->getName(), "Nullable(UInt64)");
}
CATCH

TEST_F(ColumnarLateMaterializationTest, UnreferencedEarlyTemporalColumnsSkipCast)
try
{
    context->getTimezoneInfo().resetByTimezoneName("Asia/Singapore");
    // Early blocks always include PK and commit-ts columns even when the filter only uses another column.
    auto executor = tableScan(
        {scanColumn(10, TiDB::TypeTimestamp, 6, TiDB::ColumnFlagPriKey),
         scanColumn(11, TiDB::TypeTime, 4),
         scanColumn(MutSup::extra_commit_ts_col_id, TiDB::TypeLongLong),
         scanColumn(12, TiDB::TypeLongLong)});
    pushFilter(executor, scalar(tipb::GTInt, {columnRef(3, TiDB::TypeLongLong), constructInt64LiteralTiExpr(10)}));
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    const MyDateTime utc(2026, 3, 1, 16, 0, 0, 0);
    Block raw{
        atScanOffset(createDateTimeColumn({utc, utc, utc}, 6), 0),
        atScanOffset(createColumn<Int64>({1000, 2000, 3000}), 1),
        atScanOffset(createColumn<Nullable<UInt64>>({1, 2, 3}), 2),
        atScanOffset(createColumn<Int64>({10, 11, 12}), 3)};
    auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
    const auto actions_dump = action->getExperssion()->dumpActions();
    EXPECT_EQ(actions_dump.find("ConvertTimeZoneFromUTC"), String::npos);
    EXPECT_EQ(actions_dump.find("FunctionConvertDurationFromNanos"), String::npos);
    EXPECT_EQ(actions_dump.find("CAST"), String::npos);
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(1)).type->getName(), "Int64");
    EXPECT_EQ(action->getHeader().getByName(genNameForExchangeReceiver(2)).type->getName(), "Nullable(UInt64)");
    checkSelection(*action, raw, {0, 1, 1});
}
CATCH

TEST_F(ColumnarLateMaterializationTest, TemporalInListPredicates)
try
{
    context->getTimezoneInfo().resetByTimezoneName("Asia/Singapore");
    const MyDateTime utc_match(2026, 3, 1, 16, 0, 0, 0);
    const MyDateTime utc_miss(2026, 3, 1, 17, 0, 0, 0);
    auto ts_lit = constructDateTimeLiteralTiExpr(utc_match.toPackedUInt());
    ts_lit.mutable_field_type()->set_tp(TiDB::TypeTimestamp);
    auto dt_lit = constructDateTimeLiteralTiExpr(MyDateTime(2026, 3, 2, 2, 0, 0, 0).toPackedUInt());

    constexpr Int64 dur_match = 25LL * 3600 * 1000000000 + 123400LL * 1000;
    constexpr Int64 dur_miss = 26LL * 3600 * 1000000000;
    auto dur_lit = durationLiteral(dur_match, 4);

    auto executor = tableScan({scanColumn(10, TiDB::TypeTimestamp, 6), scanColumn(11, TiDB::TypeTime, 4)});
    pushFilter(executor, scalar(tipb::InTime, {columnRef(0, TiDB::TypeTimestamp, 6), ts_lit, dt_lit}));
    pushFilter(executor, scalar(tipb::InDuration, {columnRef(1, TiDB::TypeTime, 4), dur_lit}));
    auto task = buildTask(executor);
    ASSERT_TRUE(task->isLateMaterializationFilterEligible());
    Block raw{
        atScanOffset(createDateTimeColumn({utc_match, utc_miss, MyDateTime(2026, 3, 1, 18, 0, 0, 0), {}}, 6), 0),
        atScanOffset(createColumn<Nullable<Int64>>({dur_match, dur_match, dur_match, dur_match}), 1)};
    auto action = task->buildLateMaterializationFilterAction(raw.cloneEmpty());
    checkSelection(*action, raw, {1, 0, 1, 0});
    Block raw_miss_dur{
        atScanOffset(createDateTimeColumn({utc_match, utc_match}, 6), 0),
        atScanOffset(createColumn<Nullable<Int64>>({dur_miss, {}}), 1)};
    checkSelection(*action, raw_miss_dur, {0, 0});
}
CATCH

TEST_F(ColumnarLateMaterializationTest, SelectionAloneDoesNotBypassEligibilityGate)
try
{
    auto executor = tableScan({scanColumn(10, TiDB::TypeTime)});
    google::protobuf::RepeatedPtrField<tipb::Expr> selection;
    *selection.Add()
        = scalar(tipb::EQInt, {scalar(tipb::Hour, {columnRef(0, TiDB::TypeTime)}), constructInt64LiteralTiExpr(25)});
    auto task = buildTask(executor, selection);
    String reason;
    EXPECT_FALSE(task->isLateMaterializationFilterEligible(&reason));
    EXPECT_EQ(reason, "no_pushed_down_filter");
}
CATCH
} // namespace DB::tests
#endif
