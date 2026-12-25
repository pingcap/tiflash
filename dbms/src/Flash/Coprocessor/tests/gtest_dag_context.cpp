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

#include <Common/Decimal.h>
#include <Common/TiFlashException.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/RemoteRequest.h>
#include <Storages/MutableSupport.h>
#include <TiDB/Schema/TiDB.h>
#include <gtest/gtest.h>
#include <kvproto/disaggregated.pb.h>

#include <array>
#include <limits>
#include <memory>
#include <optional>

namespace DB
{
namespace tests
{
namespace
{
constexpr UInt64 loose_mode
    = TiDBSQLMode::NO_ZERO_DATE | TiDBSQLMode::NO_ZERO_IN_DATE | TiDBSQLMode::ERROR_FOR_DIVISION_BY_ZERO;
constexpr UInt64 strict_mode = loose_mode | TiDBSQLMode::STRICT_TRANS_TABLES;

tipb::DAGRequest makeDecimalRequest(
    UInt64 flags = 0,
    std::optional<UInt64> mode = std::nullopt,
    std::optional<UInt64> limit = std::nullopt)
{
    tipb::DAGRequest request;
    request.set_flags(flags);
    if (mode)
        request.set_sql_mode(*mode);
    if (limit)
        request.set_max_allowed_packet(*limit);
    auto * root = request.mutable_root_executor();
    root->set_tp(tipb::ExecType::TypeTableScan);
    root->set_executor_id("scan");
    auto * column = root->mutable_tbl_scan()->add_columns();
    column->set_tp(TiDB::TypeNewDecimal);
    column->set_columnlen(10);
    column->set_decimal(2);
    request.add_output_offsets(0);
    request.set_encode_type(tipb::EncodeType::TypeCHBlock);
    return request;
}

template <typename Check>
void checkContextConstructors(tipb::DAGRequest & request, Check && check)
{
    const auto log = Logger::get("DAGContextTest");
    check([&] {
        return std::make_unique<
            DAGContext>(request, TablesRegionsInfo{}, NullspaceID, "", DAGRequestKind::Cop, "", 0, "", log);
    });
    check([&] { return std::make_unique<DAGContext>(request, mpp::TaskMeta{}, false); });
    check([&] {
        return std::make_unique<DAGContext>(request, disaggregated::DisaggTaskMeta{}, TablesRegionsInfo{}, "", log);
    });
    check([&] { return std::make_unique<DAGContext>(request, "DAGContextTest", 1); });
}
} // namespace

TEST(DAGContextTest, DivPrecisionIncrementDefaultAndBoundaries)
{
    auto request = makeDecimalRequest();
    checkContextConstructors(request, [](auto && make_context) {
        const auto context = make_context();
        EXPECT_EQ(context->getDivPrecisionIncrement(), DEFAULT_DIV_PRECISION_INCREMENT);
    });

    for (const Int32 increment :
         std::array<Int32, 3>{0, DEFAULT_DIV_PRECISION_INCREMENT, static_cast<Int32>(decimal_max_scale)})
    {
        SCOPED_TRACE(increment);
        request.set_div_precision_increment(increment);
        checkContextConstructors(request, [&](auto && make_context) {
            const auto context = make_context();
            EXPECT_EQ(context->getDivPrecisionIncrement(), increment);
        });
    }
}

TEST(DAGContextTest, RejectsInvalidDivPrecisionIncrement)
{
    auto request = makeDecimalRequest();
    for (const Int32 increment :
         std::array<Int32, 4>{std::numeric_limits<Int32>::min(), -1, 31, std::numeric_limits<Int32>::max()})
    {
        SCOPED_TRACE(increment);
        request.set_div_precision_increment(increment);
        checkContextConstructors(request, [](auto && make_context) {
            try
            {
                make_context();
                FAIL() << "Expected an invalid division precision increment to be rejected";
            }
            catch (const TiFlashException & e)
            {
                EXPECT_TRUE(e.getError().is(Errors::Coprocessor::BadRequest)) << e.standardText();
                EXPECT_NE(e.standardText().find("div_precision_increment"), String::npos) << e.standardText();
            }
        });
    }
}

TEST(DAGContextTest, NGramBloomSwitchSurvivesRemoteRead)
{
    tipb::DAGRequest request;
    auto * root = request.mutable_root_executor();
    root->set_tp(tipb::ExecType::TypeTableScan);
    root->set_executor_id("scan");
    auto * scan = root->mutable_tbl_scan();
    scan->add_columns()->set_tp(TiDB::TypeLongLong);
    request.add_output_offsets(0);
    request.set_encode_type(tipb::EncodeType::TypeCHBlock);
    TiDB::TableInfo table;
    table.id = 42;
    scan->set_table_id(table.id);
    // The handle column is synthesized when building the retry schema.
    scan->mutable_columns(0)->set_column_id(MutSup::extra_handle_id);
    const auto log = Logger::get("DAGContextTest");
    // Use the wire values independently of the TiFlash flag definitions.
    constexpr UInt64 short_circuit = 1u << 12u;
    constexpr UInt64 disable_bloom = 1u << 13u;
    for (const auto bits : {UInt64{0}, short_circuit, disable_bloom, short_circuit | disable_bloom})
    {
        SCOPED_TRACE(bits);
        const auto flags = TiDBSQLFlags::IN_SELECT_STMT | bits;
        request.set_flags(flags);
        DAGContext dag_context(request, TablesRegionsInfo{}, NullspaceID, "", DAGRequestKind::Cop, "", 0, "", log);
        EXPECT_EQ(dag_context.hasFlag(TiDBSQLFlags::DISABLE_TIFLASH_NGRAM_BLOOM), (bits & disable_bloom) != 0);
        const TiDBTableScan table_scan(&request.root_executor(), "scan", dag_context);
        auto retry = RemoteRequest::build({}, dag_context, table_scan, table, {}, 0, "", log);
        EXPECT_EQ(retry.dag_request.flags(), flags);
    }
}

TEST(DAGContextTest, FlagsTest)
{
    DAGContext context(1024);

    ASSERT_EQ(context.getFlags(), static_cast<UInt64>(0));

    UInt64 f = TiDBSQLFlags::TRUNCATE_AS_WARNING | TiDBSQLFlags::IN_LOAD_DATA_STMT;
    context.setFlags(f);
    ASSERT_EQ(context.getFlags(), f);

    UInt64 f1 = f | TiDBSQLFlags::TRUNCATE_AS_WARNING;
    context.addFlag(TiDBSQLFlags::TRUNCATE_AS_WARNING);
    ASSERT_EQ(context.getFlags(), f1);

    context.delFlag(TiDBSQLFlags::TRUNCATE_AS_WARNING);
    ASSERT_EQ(context.getFlags(), TiDBSQLFlags::IN_LOAD_DATA_STMT);
}

TEST(DAGContextTest, SQLSettingsPreservePresence)
{
    tipb::DAGRequest forwarded;
    const auto check = [&](std::optional<UInt64> mode, std::optional<UInt64> limit) {
        auto request = makeDecimalRequest(TiDBSQLFlags::IN_INSERT_STMT, mode, limit);
        checkContextConstructors(request, [&](auto && make_context) {
            const auto context = make_context();
            EXPECT_EQ(context->getFlags(), request.flags());
            EXPECT_EQ(context->hasSQLMode(), mode.has_value());
            EXPECT_EQ(context->getSQLMode(), mode.value_or(0));
            EXPECT_EQ(context->allowInvalidDate(), (mode.value_or(0) & TiDBSQLMode::ALLOW_INVALID_DATES) != 0);
            EXPECT_EQ(context->getMaxAllowedPacket(), limit);

            // Reuse the destination to catch stale fields across consecutive requests.
            context->fillSQLSettings(forwarded);
            EXPECT_EQ(forwarded.flags(), request.flags());
            EXPECT_EQ(forwarded.has_sql_mode(), mode.has_value());
            EXPECT_EQ(forwarded.sql_mode(), request.sql_mode());
            EXPECT_EQ(forwarded.has_max_allowed_packet(), limit.has_value());
            EXPECT_EQ(forwarded.max_allowed_packet(), request.max_allowed_packet());
        });
    };

    check(strict_mode | TiDBSQLMode::ALLOW_INVALID_DATES, 8192);
    check(std::nullopt, std::nullopt);
    check(0, 0);
    check(std::nullopt, UInt64{1} << 32);
    check(TiDBSQLMode::STRICT_TRANS_TABLES, std::nullopt);
}

TEST(DAGContextTest, SQLModeChangesPreserveExplicitZero)
{
    DAGContext context(1);
    EXPECT_FALSE(context.hasSQLMode());
    EXPECT_FALSE(context.getMaxAllowedPacket().has_value());
    context.delSQLMode(TiDBSQLMode::ALLOW_INVALID_DATES);
    EXPECT_FALSE(context.hasSQLMode());
    context.addSQLMode(TiDBSQLMode::ALLOW_INVALID_DATES);
    EXPECT_TRUE(context.allowInvalidDate());
    context.delSQLMode(TiDBSQLMode::ALLOW_INVALID_DATES);
    EXPECT_TRUE(context.hasSQLMode());
    EXPECT_EQ(context.getSQLMode(), 0);
}

TEST(DAGContextTest, RemoteReadPreservesSQLSettings)
{
    auto request = makeDecimalRequest();
    auto * scan = request.mutable_root_executor()->mutable_tbl_scan();
    scan->set_table_id(1);
    scan->mutable_columns(0)->set_column_id(2);
    TiDB::TableInfo table;
    table.id = 1;
    table.columns.emplace_back().id = 2;

    const auto build = [&] {
        DAGContext context(request, "DAGContextTest", 1);
        const TiDBTableScan table_scan(&request.root_executor(), "scan", context);
        return RemoteRequest::build({}, context, table_scan, table, {}, 0, "", Logger::get("DAGContextTest"));
    };
    const auto legacy = build();
    EXPECT_FALSE(legacy.dag_request.has_sql_mode());
    EXPECT_FALSE(legacy.dag_request.has_max_allowed_packet());

    request.set_flags(TiDBSQLFlags::IN_INSERT_STMT);
    request.set_sql_mode(0);
    request.set_max_allowed_packet(8192);
    const auto remote = build();
    EXPECT_EQ(remote.dag_request.flags(), request.flags());
    EXPECT_TRUE(remote.dag_request.has_sql_mode());
    EXPECT_EQ(remote.dag_request.sql_mode(), 0);
    EXPECT_EQ(remote.dag_request.max_allowed_packet(), 8192);
}

TEST(DAGContextTest, ConversionErrorsFollowStatementFlags)
{
    using namespace TiDBSQLFlags;
    const auto check = [](UInt64 flags, std::optional<UInt64> mode, bool should_throw, UInt64 warnings) {
        SCOPED_TRACE(flags);
        SCOPED_TRACE(mode.value_or(0));
        auto request = makeDecimalRequest(flags, mode);
        DAGContext context(request, "DAGContextTest", 1);
        EXPECT_EQ(context.canThrowOnTruncate(), should_throw);
        EXPECT_EQ(context.getWarningCount(), 0);

        const auto check_error = [&](auto && evaluate) {
            if (should_throw)
                EXPECT_THROW(evaluate(), TiFlashException);
            else
                EXPECT_NO_THROW(evaluate());
            EXPECT_EQ(context.getWarningCount(), warnings);
            context.clearWarnings();
        };
        check_error([&] { context.handleTruncateError("truncated"); });
        check_error([&] { context.handleOverflowError("overflow"); });
        check_error([&] { context.handleInvalidTime("invalid", Errors::Types::WrongValue); });
        check_error([&] { context.handleInvalidTime("truncated", Errors::Types::Truncated); });
        EXPECT_THROW(context.handleInvalidTime("other", Errors::Coprocessor::BadRequest), TiFlashException);
        EXPECT_EQ(context.getWarningCount(), 0);
    };

    check(IN_INSERT_STMT, std::nullopt, true, 0);
    check(IN_INSERT_STMT, strict_mode, true, 0);
    check(IN_UPDATE_OR_DELETE_STMT, strict_mode, true, 0);
    check(IN_INSERT_STMT | TRUNCATE_AS_WARNING, loose_mode, false, 1);
    check(IN_INSERT_STMT | TRUNCATE_AS_WARNING, strict_mode, false, 1); // INSERT IGNORE
    check(IN_SELECT_STMT | TRUNCATE_AS_WARNING, strict_mode, false, 1);
    check(IN_INSERT_STMT | IGNORE_TRUNCATE, strict_mode, false, 0);
    check(IN_INSERT_STMT | IGNORE_TRUNCATE | TRUNCATE_AS_WARNING, strict_mode, false, 0);
}

TEST(DAGContextTest, DivisionByZeroPolicy)
{
    using namespace TiDBSQLFlags;
    const auto check = [](UInt64 flags, std::optional<UInt64> mode, bool should_throw, UInt64 warnings) {
        SCOPED_TRACE(flags);
        SCOPED_TRACE(mode.value_or(0));
        auto request = makeDecimalRequest(flags, mode);
        DAGContext context(request, "DAGContextTest", 1);
        EXPECT_EQ(context.canThrowOnDivisionByZero(), should_throw);
        EXPECT_EQ(context.getWarningCount(), 0);
        if (should_throw)
        {
            EXPECT_THROW(context.handleDivisionByZero(), TiFlashException);
        }
        else
        {
            EXPECT_NO_THROW(context.handleDivisionByZero());
        }
        EXPECT_EQ(context.getWarningCount(), warnings);
    };

    check(IN_INSERT_STMT, std::nullopt, false, 0);
    check(IN_INSERT_STMT, 0, false, 0);
    check(IN_INSERT_STMT, TiDBSQLMode::STRICT_TRANS_TABLES, false, 0);
    check(IN_INSERT_STMT, loose_mode, false, 1);
    check(IN_INSERT_STMT, strict_mode, true, 0);
    check(IN_UPDATE_OR_DELETE_STMT, loose_mode | TiDBSQLMode::STRICT_ALL_TABLES, true, 0);
    check(IN_INSERT_STMT | DIVIDED_BY_ZERO_AS_WARNING, strict_mode, false, 1);
    check(IN_SELECT_STMT, strict_mode, false, 1);
}

} // namespace tests
} // namespace DB
