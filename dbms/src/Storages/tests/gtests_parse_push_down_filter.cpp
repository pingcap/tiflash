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

#include <Columns/countBytesInFilter.h>
#include <Common/typeid_cast.h>
#include <Debug/dbgQueryCompiler.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGQueryInfo.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Functions/registerFunctions.h>
#include <Interpreters/Context.h>
#include <Storages/DeltaMerge/DeltaMergeDefines.h>
#include <Storages/DeltaMerge/Filter/PushDownExecutor.h>
#include <Storages/SelectQueryInfo.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Decode/TypeMapping.h>
#include <common/logger_useful.h>
#include <tipb/executor.pb.h>

#include <ext/scope_guard.h>
#include <memory>
#include <regex>


namespace DB::tests
{

class ParsePushDownExecutorTest : public ::testing::Test
{
public:
    static void SetUpTestCase()
    {
        try
        {
            registerFunctions();
        }
        catch (DB::Exception &)
        {
            // Maybe another test has already registed, ignore exception here.
        }
    }
    void SetUp() override
    {
        ctx = DB::tests::TiFlashTestEnv::getContext();
        ctx->getTimezoneInfo().resetByTimezoneName("Asia/Shanghai");
        default_timezone_info = DB::tests::TiFlashTestEnv::getContext()->getTimezoneInfo();
    }

protected:
    LoggerPtr log = Logger::get();
    ContextPtr ctx;
    TimezoneInfo default_timezone_info;
};

DM::PushDownExecutorPtr generatePushDownExecutor(
    Context & ctx,
    const String & table_info_json,
    const String & query,
    const std::optional<TimezoneInfo> & opt_tz = std::nullopt,
    Int32 collator_id = 0,
    UInt64 flags = 0)
{
    auto timezone_info = opt_tz ? *opt_tz : ctx.getTimezoneInfo();
    const TiDB::TableInfo table_info(table_info_json, NullspaceID);
    QueryTasks query_tasks;
    auto properties = getDAGProperties("");
    properties.collator = collator_id;
    std::tie(query_tasks, std::ignore) = compileQuery(
        ctx,
        query,
        [&](const String &, const String &) { return table_info; },
        properties);
    auto & dag_request = *query_tasks[0].dag_request;
    dag_request.set_flags(dag_request.flags() | flags);
    auto log = Logger::get();
    DAGContext dag_context(dag_request, {}, NullspaceID, "", DAGRequestKind::Cop, "", 0, "", log);
    auto * previous_dag_context = ctx.getDAGContext();
    ctx.setDAGContext(&dag_context);
    SCOPE_EXIT({ ctx.setDAGContext(previous_dag_context); });
    // Don't care about regions information in this test
    google::protobuf::RepeatedPtrField<tipb::Expr> empty_condition;
    // Push down all filters
    const google::protobuf::RepeatedPtrField<tipb::Expr> & conditions = empty_condition;
    google::protobuf::RepeatedPtrField<tipb::Expr> pushed_down_filters;
    traverseExecutors(&dag_request, [&](const tipb::Executor & executor) {
        if (executor.has_selection())
        {
            pushed_down_filters = executor.selection().conditions();
            return false;
        }
        return true;
    });

    // these variables need to live long enough as it is kept as reference in `dag_query`
    const auto ann_query_info = tipb::ANNQueryInfo{};
    const auto fts_query_info = tipb::FTSQueryInfo{};
    const auto runtime_filter_ids = std::vector<int>();

    DM::ColumnDefines columns_to_read;
    columns_to_read.reserve(table_info.columns.size());
    for (const auto & column : table_info.columns)
    {
        columns_to_read.push_back(DM::ColumnDefine(column.id, column.name, getDataTypeByColumnInfo(column)));
    }
    const google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> empty_used_indexes;
    SelectQueryInfo query_info;
    query_info.dag_query = std::make_unique<DAGQueryInfo>(
        conditions,
        ann_query_info,
        fts_query_info,
        pushed_down_filters,
        empty_used_indexes,
        table_info.columns,
        runtime_filter_ids, // don't care runtime filter
        0,
        timezone_info);

    return DM::PushDownExecutor::build(
        query_info,
        columns_to_read,
        columns_to_read,
        empty_used_indexes,
        ctx,
        log,
        !table_info.getNGramBloomColumns().empty());
}

TEST_F(ParsePushDownExecutorTest, NGramBloomQuerySwitch)
try
{
    const String table = R"json({
        "id":42,"name":{"O":"docs","L":"docs"},"state":5,"pk_is_handle":false,"update_timestamp":0,
        "cols":[{"id":1,"name":{"O":"seq","L":"seq"},"offset":0,"state":5,
                 "type":{"Tp":8,"Flag":1,"Flen":20,"Decimal":0,"Charset":"binary","Collate":"binary"}},
                {"id":2,"name":{"O":"label","L":"label"},"offset":1,"state":5,
                 "type":{"Tp":15,"Flag":1,"Flen":96,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin"}}],
        "index_info":[],"tiflash_ngram_bloom":[{"column_id":2,"gram_size":3}],
        "tiflash_replica":{"Count":1}})json";
    const auto check = [&](UInt64 extra_flags, bool disabled) {
        SCOPED_TRACE(extra_flags);
        const UInt64 flags = TiDBSQLFlags::IN_SELECT_STMT | extra_flags;
        auto filter = generatePushDownExecutor(
            *ctx,
            table,
            "select seq, label from default.docs where seq > 10 and label like '%needle%'",
            std::nullopt,
            -TiDB::ITiDBCollator::UTF8MB4_BIN,
            flags);
        ASSERT_TRUE(filter->rs_operator);
        EXPECT_EQ(filter->rs_operator->getColumnIDs(), DM::ColIds{1});
        DM::NGramPredicates predicates;
        filter->rs_operator->collectNGramPredicates(predicates, {{2, 3}});
        ASSERT_EQ(predicates.size(), disabled ? 0 : 1);
        if (!disabled)
            EXPECT_EQ(predicates.front().col_id, 2);

        Block block{toVec<Int64>("seq", {7, 12, 13}), createColumn<String>({"needle", "hay", "xneedle"}, "label")};
        filter->before_where->execute(block);
        const auto & matches = *block.getByName(filter->filter_column_name).column;
        EXPECT_EQ(matches.getUInt(0), 0);
        EXPECT_EQ(matches.getUInt(1), 0);
        EXPECT_EQ(matches.getUInt(2), 1);
    };

    constexpr UInt64 short_circuit = 1u << 12u;
    check(0, false);
    check(short_circuit, false);
    check(TiDBSQLFlags::DISABLE_TIFLASH_NGRAM_BLOOM, true);
    check(short_circuit | TiDBSQLFlags::DISABLE_TIFLASH_NGRAM_BLOOM, true);
}
CATCH

// Test cases for col and literal
TEST_F(ParsePushDownExecutorTest, ColAndLiteral)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_2","O":"col_2"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";

    {
        // Equal between col and literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"666\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between col and literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 > 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater\",\"col\":\"col_2\",\"value\":\"666\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 2);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // GreaterEqual between col and literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 >= 667",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater_equal\",\"col\":\"col_2\",\"value\":\"667\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 2);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Less between col and literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 < 777",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "less");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less\",\"col\":\"col_2\",\"value\":\"777\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // LessEqual between col and literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 <= 776",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "less_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less_equal\",\"col\":\"col_2\",\"value\":\"776\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }
}
CATCH

TEST_F(ParsePushDownExecutorTest, LiteralAndCol)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_2","O":"col_2"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";
    // Test cases for literal and col (inverse direction)
    {
        // Equal between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 667 = col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"667\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // NotEqual between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 667 != col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "not_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"not_equal\",\"col\":\"col_2\",\"value\":\"667\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 667 < col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater\",\"col\":\"col_2\",\"value\":\"667\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // GreaterEqual between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 667 <= col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater_equal\",\"col\":\"col_2\",\"value\":\"667\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 2);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Less between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 777 > col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "less");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less\",\"col\":\"col_2\",\"value\":\"777\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // LessEqual between literal and col (take care of direction)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where 777 >= col_2",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "less_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less_equal\",\"col\":\"col_2\",\"value\":\"777\"}");

        Block before_where_block = Block{toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439})};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }
}
CATCH

// Test cases for Logic operator
TEST_F(ParsePushDownExecutorTest, LogicOperator)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":1,"name":{"L":"col_1","O":"col_1"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":254}},
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_2","O":"col_2"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}},
        {"comment":"","default":null,"default_bit":null,"id":3,"name":{"L":"col_3","O":"col_3"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";
    {
        // Not
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select col_1, col_2 from default.t_111 where NOT col_2=666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "not");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"not\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"666\"}]}");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // And
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' and col_2 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"and","children":\[\{"op":"unsupported",.*\},\{"op":"equal","col":"col_2","value":"666"\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // OR
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 = 789 or col_2 = 777",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"or\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"equal\","
            "\"col\":\"col_2\",\"value\":\"777\"}]}");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 0);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    // More complicated
    {
        // And with "not supported"
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' and not col_2 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"and","children":\[\{"op":"unsupported",.*\},\{"op":"not","children":\[\{"op":"equal","col":"col_2","value":"666"\}\]\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // And with not
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 = 789 and not col_3 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 3);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"and\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"not\","
            "\"children\":[{\"op\":\"equal\",\"col\":\"col_3\",\"value\":\"666\"}]}]}");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 0);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // And with or
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 = 789 and (col_3 = 666 or col_3 = 678)",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 3);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 3);
        EXPECT_EQ(rs_operator->getColumnIDs()[2], 3);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"and\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"or\","
            "\"children\":[{\"op\":\"equal\",\"col\":\"col_3\",\"value\":\"666\"},{\"op\":\"equal\",\"col\":\"col_3\","
            "\"value\":\"678\"}]}]}");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 789, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 1);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // Or with "not supported"
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' or col_2 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"or","children":\[\{"op":"unsupported",.*\},\{"op":"equal","col":"col_2","value":"666"\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 1, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 2);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // Or with not
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' or not col_2 = 666",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"or","children":\[\{"op":"unsupported",.*\},\{"op":"not","children":\[\{"op":"equal","col":"col_2","value":"666"\}\]\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 666, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 2);
    }

    {
        // And between col and literal (not supported since And only support when child is ColumnExpr)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 and 1",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(
            rs_operator->toDebugString(),
            R"raw({"op":"and","children":[{"op":"unsupported","reason":"child of logical and is not function, expr.tp=ColumnRef"},{"op":"unsupported","reason":"child of logical and is not function, expr.tp=Uint64"}]})raw");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 666, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 6);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Or between col and literal (not supported since Or only support when child is ColumnExpr)
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            "select * from default.t_111 where col_2 or 1",
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(
            rs_operator->toDebugString(),
            R"raw({"op":"or","children":[{"op":"unsupported","reason":"child of logical operator is not function, child_type=ColumnRef"},{"op":"unsupported","reason":"child of logical operator is not function, child_type=Uint64"}]})raw");

        Block before_where_block = Block{
            {toVec<String>("col_1", {"a", "b", "c", "test1", "d", "test1", "pingcap", "tiflash"}),
             toVec<Int64>("col_2", {0, 666, 0, 1, 121, 666, 667, 888439}),
             toVec<Int64>("col_3", {3, 121, 0, 121, 121, 666, 667, 888439})}};
        EXPECT_FALSE(filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        EXPECT_TRUE(col->isColumnConst()); // always true, so filter column is const column
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    // TODO: add is null and is not null test case
    // after test framework support nullable column
}
CATCH

// Test cases for date,datetime,timestamp column
TEST_F(ParsePushDownExecutorTest, TimestampColumn)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":4,"name":{"L":"col_timestamp","O":"col_time"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":5,"Elems":null,"Flag":1,"Flen":0,"Tp":7}},
        {"comment":"","default":null,"default_bit":null,"id":5,"name":{"L":"col_datetime","O":"col_datetime"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":5,"Elems":null,"Flag":1,"Flen":0,"Tp":12}},
        {"comment":"","default":null,"default_bit":null,"id":6,"name":{"L":"col_date","O":"col_date"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":5,"Elems":null,"Flag":1,"Flen":0,"Tp":14}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";

    String datetime = "1970-01-01 00:00:01.000000";
    ReadBufferFromMemory read_buffer(datetime.c_str(), datetime.size());
    UInt64 origin_time_stamp;
    ASSERT_TRUE(tryReadMyDateTimeText(origin_time_stamp, 6, read_buffer));

    // Rough filters keep DATETIME literals in session time and project the pack bounds instead.
    {
        auto ctx = TiFlashTestEnv::getContext();
        // Greater between TimeStamp col and Datetime literal, use Asia/Shanghai timezone
        auto & timezone_info = ctx->getTimezoneInfo();
        timezone_info.resetByTimezoneName("Asia/Shanghai");

        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            String("select * from default.t_111 where col_timestamp > cast_string_datetime('") + datetime
                + String("')"),
            timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 4);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(
                R"json({{"op":"greater","col":"col_timestamp","value":"{}"}} [session_timezone=Asia/Shanghai])json",
                origin_time_stamp));

        Block before_where_block = Block{
            {toVec<UInt64>(
                 "col_timestamp",
                 {12, 1, 1802216106174185472, 1802216106174185472, 1, 43, 1802216106174185472, 888439}),
             toVec<UInt64>(
                 "col_datetime",
                 {1849259496301477883,
                  1849559496301477888,
                  0,
                  1,
                  1849259496301477888,
                  1849559496301477888,
                  667,
                  888439}),
             toVec<Int64>(
                 "col_date",
                 {-1849559496301477888, 1849259496301477888, 0, 121, 121, 1849259496301477888, 667, 888439})}};
        ASSERT_TRUE(filter->extra_cast);
        filter->extra_cast->execute(before_where_block);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 3);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between TimeStamp col and Datetime literal, use Chicago timezone
        auto ctx = TiFlashTestEnv::getContext();
        auto & timezone_info = ctx->getTimezoneInfo();
        timezone_info.resetByTimezoneName("America/Chicago");

        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            String("select * from default.t_111 where col_timestamp > cast_string_datetime('") + datetime
                + String("')"),
            timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 4);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(
                R"json({{"op":"greater","col":"col_timestamp","value":"{}"}} [session_timezone=America/Chicago])json",
                origin_time_stamp));

        Block before_where_block = Block{
            {toVec<UInt64>(
                 "col_timestamp",
                 {1849559496301477888,
                  1849560389654675456,
                  1949560389654675456,
                  1849259496301477888,
                  1849560389654675452,
                  1849559416301477888,
                  1849559496301477833,
                  888439}),
             toVec<UInt64>(
                 "col_datetime",
                 {1849259496301477883,
                  1849559496301477888,
                  0,
                  1,
                  1849259496301477888,
                  1849559496301477888,
                  667,
                  888439}),
             toVec<Int64>(
                 "col_date",
                 {-1849559496301477888, 1849259496301477888, 0, 121, 121, 1849259496301477888, 667, 888439})}};
        ASSERT_TRUE(filter->extra_cast);
        filter->extra_cast->execute(before_where_block);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between TimeStamp col and Datetime literal, use a fixed +08:00 offset
        auto ctx = TiFlashTestEnv::getContext();
        auto & timezone_info = ctx->getTimezoneInfo();
        timezone_info.resetByTimezoneOffset(28800);

        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            String("select * from default.t_111 where col_timestamp > cast_string_datetime('") + datetime
                + String("')"),
            timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 4);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(
                R"json({{"op":"greater","col":"col_timestamp","value":"{}"}} [session_timezone=28800])json",
                origin_time_stamp));

        Block before_where_block = Block{
            {toVec<UInt64>(
                 "col_timestamp",
                 {1849559496301477888,
                  1849560389654675456,
                  1949560389654675456,
                  1849259496301477888,
                  1849560389654675452,
                  1849559416301477888,
                  1849559496301477833,
                  888439}),
             toVec<UInt64>(
                 "col_datetime",
                 {1849259496301477883,
                  1849559496301477888,
                  0,
                  1,
                  1849259496301477888,
                  1849559496301477888,
                  667,
                  888439}),
             toVec<Int64>(
                 "col_date",
                 {-1849559496301477888, 1849259496301477888, 0, 121, 121, 1849259496301477888, 667, 888439})}};
        ASSERT_TRUE(filter->extra_cast);
        filter->extra_cast->execute(before_where_block);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 7);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between Datetime col and Datetime literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            String("select * from default.t_111 where col_datetime > cast_string_datetime('") + datetime + String("')"),
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 5);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            String("{\"op\":\"greater\",\"col\":\"col_datetime\",\"value\":\"") + toString(origin_time_stamp)
                + String("\"}"));

        Block before_where_block = Block{
            {toVec<UInt64>(
                 "col_timestamp",
                 {1849559496301477888,
                  1849560389654675456,
                  1949560389654675456,
                  1849259496301477888,
                  1849560389654675452,
                  1849559416301477888,
                  1849559496301477833,
                  888439}),
             toVec<UInt64>(
                 "col_datetime",
                 {1849259496301477883,
                  1849559496301477888,
                  0,
                  1,
                  1849259496301477888,
                  1849559496301477888,
                  667,
                  888439}),
             toVec<Int64>(
                 "col_date",
                 {-1849559496301477888, 1849259496301477888, 0, 121, 121, 1849259496301477888, 667, 888439})}};
        EXPECT_TRUE(!filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 4);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }

    {
        // Greater between Date col and Datetime literal
        auto filter = generatePushDownExecutor(
            *ctx,
            table_info_json,
            String("select * from default.t_111 where col_date > cast_string_datetime('") + datetime + String("')"),
            default_timezone_info);
        const auto & rs_operator = filter->rs_operator;
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 6);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            String("{\"op\":\"greater\",\"col\":\"col_date\",\"value\":\"") + toString(origin_time_stamp)
                + String("\"}"));

        Block before_where_block = Block{
            {toVec<UInt64>(
                 "col_timestamp",
                 {1849559496301477888,
                  1849560389654675456,
                  1949560389654675456,
                  1849259496301477888,
                  1849560389654675452,
                  1849559416301477888,
                  1849559496301477833,
                  888439}),
             toVec<UInt64>(
                 "col_datetime",
                 {1849259496301477883,
                  1849559496301477888,
                  0,
                  1,
                  1849259496301477888,
                  1849559496301477888,
                  667,
                  888439}),
             toVec<Int64>(
                 "col_date",
                 {-1849559496301477888,
                  1849560046057291779,
                  0,
                  121,
                  1849560046057291798,
                  1849259496301477888,
                  667,
                  888439})}};
        EXPECT_TRUE(!filter->extra_cast);
        filter->before_where->execute(before_where_block);
        EXPECT_EQ(before_where_block.rows(), 8);
        auto & col = before_where_block.getByName(filter->filter_column_name).column;
        const auto * concrete_column = typeid_cast<const ColumnUInt8 *>(&(*col));
        EXPECT_EQ(countBytesInFilter(concrete_column->getData()), 3);
        EXPECT_EQ(filter->filter_columns->size(), 1);
    }
}
CATCH

} // namespace DB::tests
