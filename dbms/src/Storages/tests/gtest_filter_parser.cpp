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

#include <Debug/MockTiDB.h>
#include <Debug/dbgFuncCoprocessorUtils.h>
#include <Debug/dbgQueryCompiler.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGExpressionAnalyzer.h>
#include <Flash/Coprocessor/DAGQueryInfo.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Flash/Coprocessor/InterpreterUtils.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Functions/registerFunctions.h>
#include <Interpreters/Context.h>
#include <Storages/AlterCommands.h>
#include <Storages/DeltaMerge/DeltaMergeDefines.h>
#include <Storages/DeltaMerge/Filter/Like.h>
#include <Storages/DeltaMerge/Filter/RSOperator.h>
#include <Storages/DeltaMerge/FilterParser/FilterParser.h>
#include <Storages/DeltaMerge/Index/RSResult.h>
#include <Storages/KVStore/TMTContext.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/SchemaNameMapper.h>
#include <common/logger_useful.h>

#include <regex>


namespace DB::tests
{

class FilterParserTest : public ::testing::Test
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
            // Maybe another test has already registered, ignore exception here.
        }
    }

    FilterParserTest()
        : log(Logger::get())
        , ctx(TiFlashTestEnv::getContext())
    {
        default_timezone_info = ctx->getTimezoneInfo();
    }

protected:
    LoggerPtr log;
    ContextPtr ctx;
    static TimezoneInfo default_timezone_info;
    DM::RSOperatorPtr generateRsOperator(
        String table_info_json,
        const String & query,
        TimezoneInfo & timezone_info = default_timezone_info);
    DM::RSOperatorPtr parseConditions(
        String table_info_json,
        const google::protobuf::RepeatedPtrField<tipb::Expr> & conditions,
        TimezoneInfo & timezone_info = default_timezone_info);
};

TimezoneInfo FilterParserTest::default_timezone_info;

DM::RSOperatorPtr FilterParserTest::parseConditions(
    const String table_info_json,
    const google::protobuf::RepeatedPtrField<tipb::Expr> & conditions,
    TimezoneInfo & timezone_info)
{
    const TiDB::TableInfo table_info(table_info_json, NullspaceID);

    DM::ColumnDefines columns_to_read;
    columns_to_read.reserve(table_info.columns.size());
    for (const auto & column : table_info.columns)
    {
        columns_to_read.push_back(DM::ColumnDefine(column.id, column.name, getDataTypeByColumnInfo(column)));
    }
    // these variables need to live long enough as it is kept as reference in `dag_query`
    const auto ann_query_info = tipb::ANNQueryInfo{};
    const auto fts_query_info = tipb::FTSQueryInfo{};
    const auto runtime_filter_ids = std::vector<int>();
    const google::protobuf::RepeatedPtrField<tipb::Expr> pushed_down_filters{}; // don't care pushed down filters
    const google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> empty_used_indexes{}; // don't care used indexes
    std::unique_ptr<DAGQueryInfo> dag_query = std::make_unique<DAGQueryInfo>(
        conditions,
        ann_query_info,
        fts_query_info,
        pushed_down_filters,
        empty_used_indexes,
        table_info.columns,
        runtime_filter_ids, // don't care runtime filter
        0,
        timezone_info);
    DM::FilterParser::ColumnIDToAttrMap column_id_to_attr;
    for (const auto & cd : columns_to_read)
    {
        column_id_to_attr[cd.id] = DM::Attr{.col_name = cd.name, .col_id = cd.id, .type = cd.type};
    }

    return DM::FilterParser::parseDAGQuery(*dag_query, table_info.columns, column_id_to_attr, log);
}

DM::RSOperatorPtr FilterParserTest::generateRsOperator(
    const String table_info_json,
    const String & query,
    TimezoneInfo & timezone_info)
{
    const TiDB::TableInfo table_info(table_info_json, NullspaceID);

    QueryTasks query_tasks;
    std::tie(query_tasks, std::ignore) = compileQuery(
        *ctx,
        query,
        [&](const String &, const String &) { return table_info; },
        getDAGProperties(""));
    auto & dag_request = *query_tasks[0].dag_request;
    DAGContext dag_context(dag_request, {}, NullspaceID, "", DAGRequestKind::Cop, "", 0, "", log);
    ctx->setDAGContext(&dag_context);
    // Don't care about regions information in this test
    google::protobuf::RepeatedPtrField<tipb::Expr> conditions;
    traverseExecutors(&dag_request, [&](const tipb::Executor & executor) {
        if (executor.has_selection())
        {
            conditions = executor.selection().conditions();
            return false;
        }
        return true;
    });

    return parseConditions(table_info_json, conditions, timezone_info);
}

tipb::Expr buildColumnRefExpr(const TiDB::ColumnInfo & column_info, Int64 column_index)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ColumnRef);
    *expr.mutable_field_type() = columnInfoToFieldType(column_info);
    WriteBufferFromOwnString ss;
    encodeDAGInt64(column_index, ss);
    expr.set_val(ss.releaseStr());
    return expr;
}

tipb::Expr buildDecimalLiteralExpr(Decimal64 value, UInt32 precision, UInt32 scale)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::MysqlDecimal);
    auto * field_type = expr.mutable_field_type();
    field_type->set_tp(TiDB::TypeNewDecimal);
    field_type->set_flen(precision);
    field_type->set_decimal(scale);
    WriteBufferFromOwnString ss;
    encodeDAGDecimal(Field(DecimalField<Decimal64>(value, scale)), ss);
    expr.set_val(ss.releaseStr());
    return expr;
}

tipb::Expr buildScalarFuncExpr(tipb::ScalarFuncSig sig, std::initializer_list<tipb::Expr> children)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ScalarFunc);
    expr.set_sig(sig);
    auto * field_type = expr.mutable_field_type();
    field_type->set_tp(TiDB::TypeLongLong);
    field_type->set_flag(TiDB::ColumnFlagUnsigned);
    for (const auto & child : children)
        expr.add_children()->CopyFrom(child);
    return expr;
}

TEST_F(FilterParserTest, NGramLike)
try
{
    using Collator = TiDB::ITiDBCollator;

    TiDB::ColumnInfos columns(1);
    columns[0].id = 17;
    columns[0].tp = TiDB::TypeVarString;
    auto type = makeNullable(std::make_shared<DataTypeString>());
    auto parse = [&](const tipb::Expr & expr, bool enabled = true) {
        google::protobuf::RepeatedPtrField<tipb::Expr> filters;
        *filters.Add() = expr;
        const google::protobuf::RepeatedPtrField<tipb::Expr> pushed_down;
        const tipb::ANNQueryInfo ann;
        const tipb::FTSQueryInfo fts;
        const google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
        const std::vector<int> runtime_filters;
        const DAGQueryInfo
            dag(filters, ann, fts, pushed_down, used_indexes, columns, runtime_filters, 0, default_timezone_info);
        const DM::Attr attr{"label", columns[0].id, type};
        return DM::FilterParser::parseDAGQuery(dag, columns, {{attr.col_id, attr}}, log, enabled);
    };

    auto column = constructInt64LiteralTiExpr(0);
    column.set_tp(tipb::ExprType::ColumnRef);
    column.mutable_field_type()->set_tp(TiDB::TypeVarString);
    auto function = [](tipb::ScalarFuncSig sig, const std::vector<tipb::Expr> & args) {
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        for (const auto & arg : args)
            *expr.add_children() = arg;
        return expr;
    };
    auto lower = function(tipb::ScalarFuncSig::LowerUTF8, {column});
    lower.mutable_field_type()->set_tp(TiDB::TypeVarString);
    auto like = [&](const tipb::Expr & input, const String & pattern, Int64 escape = '\\') {
        auto expr = function(
            tipb::ScalarFuncSig::LikeSig,
            {input, constructStringLiteralTiExpr(pattern), constructInt64LiteralTiExpr(escape)});
        expr.mutable_field_type()->set_tp(TiDB::TypeLongLong);
        expr.mutable_field_type()->set_collate(-Collator::UTF8MB4_BIN);
        return expr;
    };

    std::vector<DM::NGramBloomPayload> packs;
    // Unicode LOWER can produce an ASCII 'k' from the Kelvin sign.
    for (const auto & value : Strings{"ID:key-42", "absent", "Key"})
    {
        DM::NGramBloomFilter filter(3);
        filter.add(value);
        packs.emplace_back(DM::NGramBloomPayload::encode(filter));
    }
    DataTypePtr summary_type = type;
    const auto ngram_columns = [&](const tipb::Expr & expr, bool enabled = true) {
        auto op = parse(expr, enabled);
        DM::NGramPredicates groups;
        op->collectNGramPredicates(groups, {{columns[0].id, 3}});
        DM::ColIds ids;
        for (const auto & group : groups)
            ids.push_back(group.col_id);
        return ids;
    };
    const auto evaluate = [&](const tipb::Expr & expr, size_t start = 0, size_t count = 3) {
        auto op = parse(expr);
        auto results = op->roughCheck(start, count, {});
        DM::NGramPredicates groups;
        op->collectNGramPredicates(groups, {{columns[0].id, 3}});
        if (start > packs.size() || count > packs.size() - start)
            return results;
        for (const auto & group : groups)
        {
            DM::NGramBloomProbe probe(group, summary_type);
            for (size_t i = 0; i < count; ++i)
                if (results[i].isUse())
                    probe(i, packs[start + i]);
            probe.apply(results);
        }
        return results;
    };
    const auto some = DM::RSResult::SomeNull;
    const auto none = DM::RSResult::NoneNull;

    const auto key = like(column, "%key%");
    const DM::ColIds expected_ids{columns[0].id};
    EXPECT_EQ(ngram_columns(key), expected_ids);
    EXPECT_EQ(evaluate(key), (DM::RSResults{some, none, some}));
    EXPECT_EQ(evaluate(like(column, "%absent%")), (DM::RSResults{none, some, none}));
    EXPECT_EQ(evaluate(key, 1, 1), (DM::RSResults{none}));
    EXPECT_EQ(evaluate(key, 1, 3), DM::RSResults(3, some));
    EXPECT_EQ(parse(key)->roughCheck(0, 3, {}), DM::RSResults(3, some));
    EXPECT_TRUE(ngram_columns(key, false).empty());
    EXPECT_EQ(parse(key)->buildSets({})->type, DM::ColumnRangeType::Unsupported);

    auto lower_like = like(lower, "%key%");
    EXPECT_EQ(evaluate(lower_like), (DM::RSResults{some, none, some}));
    const auto lowered = executeFunction(
        *ctx,
        "lowerUTF8",
        ColumnsWithTypeAndName{createColumn<String>({"Key"})},
        nullptr,
        "",
        /*raw_function_test*/ true);
    const auto matched = executeFunction(
        *ctx,
        "like3Args",
        {lowered, createConstColumn<String>(1, "%key%"), createConstColumn<Int32>(1, '\\')},
        Collator::getCollator(Collator::UTF8MB4_BIN),
        "",
        /*raw_function_test*/ true);
    ASSERT_EQ(matched.column->getUInt(0), 1);

    lower.set_sig(tipb::ScalarFuncSig::Lower);
    auto binary_like = like(lower, "%key%");
    binary_like.mutable_field_type()->set_collate(-Collator::BINARY);
    EXPECT_EQ(evaluate(binary_like), (DM::RSResults{some, none, some}));

    // Only LowerUTF8 saves a per-row conversion when probing a single candidate pack.
    const auto expect_lower_utf8 = [&](const tipb::Expr & expr, bool expected) {
        const auto op = parse(expr);
        DM::NGramPredicates groups;
        op->collectNGramPredicates(groups, {{columns[0].id, 3}});
        ASSERT_EQ(groups.size(), 1);
        ASSERT_EQ(groups.front().predicates.size(), 1);
        EXPECT_EQ(groups.front().predicates.front()->hasLowerUTF8Input(), expected);
    };
    expect_lower_utf8(key, false);
    expect_lower_utf8(binary_like, false);
    expect_lower_utf8(lower_like, true);

    EXPECT_EQ(ngram_columns(function(tipb::ScalarFuncSig::LogicalAnd, {key, lower_like})), expected_ids);
    auto disjunction = function(tipb::ScalarFuncSig::LogicalOr, {key, lower_like});
    auto negation = function(tipb::ScalarFuncSig::UnaryNotInt, {key});
    EXPECT_TRUE(ngram_columns(disjunction).empty());
    EXPECT_TRUE(ngram_columns(negation).empty());
    EXPECT_EQ(evaluate(disjunction), DM::RSResults(3, DM::RSResult::Some));
    EXPECT_EQ(evaluate(negation), DM::RSResults(3, DM::RSResult::Some));
    // Even though another child uses the same column, neither the OR nor NOT may probe it.
    EXPECT_EQ(
        evaluate(function(tipb::ScalarFuncSig::LogicalAnd, {lower_like, negation})),
        (DM::RSResults{some, none, some}));
    EXPECT_EQ(
        evaluate(function(tipb::ScalarFuncSig::LogicalAnd, {lower_like, disjunction})),
        (DM::RSResults{some, none, some}));

    auto row_pattern = key;
    *row_pattern.mutable_children(1) = column;
    EXPECT_TRUE(ngram_columns(row_pattern).empty());
    EXPECT_TRUE(ngram_columns(like(column, "%ab_c%")).empty());
    EXPECT_TRUE(ngram_columns(like(column, "literal", 128)).empty());
    EXPECT_EQ(ngram_columns(like(column, "%中!_En%", '!')), expected_ids);
    EXPECT_TRUE(ngram_columns(like(column, "%key\xff%")).empty());
    auto cast = function(tipb::ScalarFuncSig::CastStringAsString, {column});
    cast.mutable_field_type()->set_tp(TiDB::TypeVarString);
    cast.mutable_field_type()->set_collate(-Collator::UTF8MB4_BIN);
    EXPECT_TRUE(ngram_columns(like(cast, "%key%")).empty());
    for (auto collate : {Collator::UTF8MB4_BIN, Collator::UTF8_BIN, Collator::BINARY})
    {
        auto expr = key;
        expr.mutable_field_type()->set_collate(-collate);
        EXPECT_EQ(ngram_columns(expr), expected_ids);
        expr.mutable_field_type()->set_collate(collate);
        EXPECT_TRUE(ngram_columns(expr).empty());
    }
    for (int collate :
         {0,
          -Collator::UTF8MB4_GENERAL_CI,
          -Collator::UTF8MB4_UNICODE_CI,
          static_cast<int>(Collator::UTF8MB4_GENERAL_CI),
          static_cast<int>(Collator::UTF8MB4_UNICODE_CI)})
    {
        auto unsupported = key;
        unsupported.mutable_field_type()->set_collate(collate);
        EXPECT_TRUE(ngram_columns(unsupported).empty());
    }

    columns[0].setGeneratedColumnFlag();
    EXPECT_TRUE(ngram_columns(key).empty());
    columns[0].clearGeneratedColumnFlag();

    summary_type = std::make_shared<DataTypeString>();
    EXPECT_EQ(evaluate(key), DM::RSResults(3, some));
}
CATCH

// Test cases for col and literal
TEST_F(FilterParserTest, ColAndLiteral)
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

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(1);
        inverted->set_column_id(2);
        used_indexes.Add(std::move(columnar_info));
    }

    {
        // Equal between col and literal
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 = 666");
        EXPECT_EQ(rs_operator->name(), "equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"666\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: {666}");
    }

    {
        // Greater between col and literal
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 > 666");
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater\",\"col\":\"col_2\",\"value\":\"666\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [667, 9223372036854775807]");
    }

    {
        // GreaterEqual between col and literal
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 >= 667");
        EXPECT_EQ(rs_operator->name(), "greater_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater_equal\",\"col\":\"col_2\",\"value\":\"667\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [667, 9223372036854775807]");
    }

    {
        // Less between col and literal
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 < 777");
        EXPECT_EQ(rs_operator->name(), "less");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less\",\"col\":\"col_2\",\"value\":\"777\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [-9223372036854775808, 776]");
    }

    {
        // LessEqual between col and literal
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 <= 776");
        EXPECT_EQ(rs_operator->name(), "less_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less_equal\",\"col\":\"col_2\",\"value\":\"776\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [-9223372036854775808, 776]");
    }
}
CATCH

TEST_F(FilterParserTest, LiteralAndCol)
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

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(1);
        inverted->set_column_id(2);
        used_indexes.Add(std::move(columnar_info));
    }

    // Test cases for literal and col (inverse direction)
    {
        // Equal between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 667 = col_2");
        EXPECT_EQ(rs_operator->name(), "equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"667\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: {667}");
    }

    {
        // NotEqual Equal between literal and col
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where -9223372036854775808 != col_2");
        EXPECT_EQ(rs_operator->name(), "not_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"not_equal\",\"col\":\"col_2\",\"value\":\"-9223372036854775808\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [-9223372036854775807, 9223372036854775807]");
    }

    {
        // NotEqual between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 667 != col_2");
        EXPECT_EQ(rs_operator->name(), "not_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"not_equal\",\"col\":\"col_2\",\"value\":\"667\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: {[-9223372036854775808, 666], [668, 9223372036854775807]}");
    }

    {
        // Greater between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 667 < col_2");
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater\",\"col\":\"col_2\",\"value\":\"667\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [668, 9223372036854775807]");
    }

    {
        // GreaterEqual between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 667 <= col_2");
        EXPECT_EQ(rs_operator->name(), "greater_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"greater_equal\",\"col\":\"col_2\",\"value\":\"667\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [667, 9223372036854775807]");
    }

    {
        // Less between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 777 > col_2");
        EXPECT_EQ(rs_operator->name(), "less");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less\",\"col\":\"col_2\",\"value\":\"777\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [-9223372036854775808, 776]");
    }

    {
        // LessEqual between literal and col (take care of direction)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where 777 >= col_2");
        EXPECT_EQ(rs_operator->name(), "less_equal");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->toDebugString(), "{\"op\":\"less_equal\",\"col\":\"col_2\",\"value\":\"777\"}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: [-9223372036854775808, 777]");
    }
}
CATCH

// Test cases for Logic operator
TEST_F(FilterParserTest, LogicOperator)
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

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(1);
        inverted->set_column_id(2);
        used_indexes.Add(std::move(columnar_info));
    }
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(2);
        inverted->set_column_id(3);
        used_indexes.Add(std::move(columnar_info));
    }

    {
        // Not
        auto rs_operator
            = generateRsOperator(table_info_json, "select col_1, col_2 from default.t_111 where NOT col_2=666");
        EXPECT_EQ(rs_operator->name(), "not");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"not\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"666\"}]}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: {[-9223372036854775808, 665], [667, 9223372036854775807]}");
    }

    {
        // And
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_1 = 'test1' and col_2 = 666");
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"and","children":\[\{"op":"unsupported",.*\},\{"op":"equal","col":"col_2","value":"666"\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        // Keep Unsupported so that negating this AND cannot discard matching rows.
        EXPECT_EQ(sets->toDebugString(), "And[2: {666}, Unsupported]");
        EXPECT_EQ(sets->invert()->type, DM::ColumnRangeType::Unsupported);
    }

    {
        // OR
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 = 789 or col_2 = 777");
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"or\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"equal\","
            "\"col\":\"col_2\",\"value\":\"777\"}]}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: {777, 789}");
    }

    {
        // OR
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 > 789 or col_2 < 791");
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 2);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"or\",\"children\":[{\"op\":\"greater\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"less\","
            "\"col\":\"col_2\",\"value\":\"791\"}]}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "2: ALL");
    }

    // More complicated
    {
        // And with "not supported"
        auto rs_operator = generateRsOperator(
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' and not col_2 = 666");
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"and","children":\[\{"op":"unsupported",.*\},\{"op":"not","children":\[\{"op":"equal","col":"col_2","value":"666"\}\]\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(
            sets->toDebugString(),
            "And[2: {[-9223372036854775808, 665], [667, 9223372036854775807]}, Unsupported]");
        EXPECT_EQ(sets->invert()->type, DM::ColumnRangeType::Unsupported);
    }

    {
        // And with not
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 = 789 and not col_3 = 666");
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 3);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"and\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"not\","
            "\"children\":[{\"op\":\"equal\",\"col\":\"col_3\",\"value\":\"666\"}]}]}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "And[3: {[-9223372036854775808, 665], [667, 9223372036854775807]}, 2: {789}]");
    }

    {
        // And with or
        auto rs_operator = generateRsOperator(
            table_info_json,
            "select * from default.t_111 where col_2 = 789 and (col_3 = 666 or col_3 = 678)");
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
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "And[3: {666, 678}, 2: {789}]");
    }

    {
        // Or with "not supported"
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_1 = 'test1' or col_2 = 666");
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"or","children":\[\{"op":"unsupported",.*\},\{"op":"equal","col":"col_2","value":"666"\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // Or with not
        auto rs_operator = generateRsOperator(
            table_info_json,
            "select * from default.t_111 where col_1 = 'test1' or not col_2 = 666");
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        std::regex rx(
            R"(\{"op":"or","children":\[\{"op":"unsupported",.*\},\{"op":"not","children":\[\{"op":"equal","col":"col_2","value":"666"\}\]\}\]\})");
        EXPECT_TRUE(std::regex_search(rs_operator->toDebugString(), rx));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // And with IsNULL
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 = 789 and col_3 is null");
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 2);
        EXPECT_EQ(rs_operator->getColumnIDs()[1], 3);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            "{\"op\":\"and\",\"children\":[{\"op\":\"equal\",\"col\":\"col_2\",\"value\":\"789\"},{\"op\":\"isnull\","
            "\"col\":\"col_3\"}]}");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "And[2: {789}, Unsupported]");
        EXPECT_EQ(sets->invert()->type, DM::ColumnRangeType::Unsupported);
    }

    // Exercise the parser-to-index path: NOT of a partially supported AND must keep every candidate.
    for (const auto & query : {
             "select * from default.t_111 where not (col_1 = 'test1' and col_2 = 666)",
             "select * from default.t_111 where not (col_2 = 666 and col_1 = 'test1')",
             "select * from default.t_111 where not ((col_1 = 'test1' and col_2 = 666) and col_3 = 789)",
             "select * from default.t_111 where not (col_2 = 789 and col_3 is null)",
         })
    {
        SCOPED_TRACE(query);
        auto rs_operator = generateRsOperator(table_info_json, query);
        auto sets = rs_operator->buildSets(used_indexes);
        ASSERT_NE(sets, nullptr);
        ASSERT_EQ(sets->type, DM::ColumnRangeType::Unsupported);
        auto bitmap = sets->check({}, 3);
        ASSERT_NE(bitmap, nullptr);
        EXPECT_EQ(bitmap->toDebugString(), "111");
    }

    {
        // And between col and literal (not supported since And only support when child is ColumnExpr)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 and 1");
        EXPECT_EQ(rs_operator->name(), "and");
        EXPECT_EQ(
            rs_operator->toDebugString(),
            R"raw({"op":"and","children":[{"op":"unsupported","reason":"child of logical and is not function, expr.tp=ColumnRef"},{"op":"unsupported","reason":"child of logical and is not function, expr.tp=Uint64"}]})raw");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // Or between col and literal (not supported since Or only support when child is ColumnExpr)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_2 or 1");
        EXPECT_EQ(rs_operator->name(), "or");
        EXPECT_EQ(
            rs_operator->toDebugString(),
            R"raw({"op":"or","children":[{"op":"unsupported","reason":"child of logical operator is not function, child_type=ColumnRef"},{"op":"unsupported","reason":"child of logical operator is not function, child_type=Uint64"}]})raw");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // IsNull with FunctionExpr (not supported since IsNull only support when child is ColumnExpr)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where (col_2 > 1) is null");
        EXPECT_EQ(rs_operator->name(), "unsupported");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }
}
CATCH

// Test cases for date,datetime,timestamp column
TEST_F(FilterParserTest, TimestampColumn)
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

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(1);
        inverted->set_column_id(4);
        used_indexes.Add(std::move(columnar_info));
    }
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(2);
        inverted->set_column_id(5);
        used_indexes.Add(std::move(columnar_info));
    }
    {
        auto columnar_info = tipb::ColumnarIndexInfo();
        columnar_info.set_index_type(tipb::ColumnarIndexType::TypeInverted);
        auto * inverted = columnar_info.mutable_inverted_query_info();
        inverted->set_index_id(3);
        inverted->set_column_id(6);
        used_indexes.Add(std::move(columnar_info));
    }

    String datetime = "2021-10-26 17:00:00.00000";
    ReadBufferFromMemory read_buffer(datetime.c_str(), datetime.size());
    UInt64 origin_time_stamp;
    ASSERT_TRUE(tryReadMyDateTimeText(origin_time_stamp, 6, read_buffer));

    const auto check_timestamp = [&](TimezoneInfo & timezone_info) {
        auto rs_operator = generateRsOperator(
            table_info_json,
            fmt::format("select * from default.t_111 where col_timestamp > cast_string_datetime('{}')", datetime),
            timezone_info);
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 4);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(R"json({{"op":"greater","col":"col_timestamp","value":"{}"}})json", origin_time_stamp)
                + (timezone_info.is_utc_timezone
                       ? ""
                       : fmt::format(
                           " [session_timezone={}]",
                           timezone_info.is_name_based ? timezone_info.timezone_name
                                                       : std::to_string(timezone_info.timezone_offset))));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(
            sets->toDebugString(),
            timezone_info.is_utc_timezone ? fmt::format("4: [{}, 18446744073709551615]", origin_time_stamp + 1)
                                          : "Unsupported");
    };
    TimezoneInfo timezone_info = TiFlashTestEnv::getContext()->getTimezoneInfo();
    check_timestamp(timezone_info);
    timezone_info.resetByTimezoneName("America/Chicago");
    check_timestamp(timezone_info);
    timezone_info.resetByTimezoneOffset(28800);
    check_timestamp(timezone_info);

    {
        // Greater between Datetime col and Datetime literal
        auto rs_operator = generateRsOperator(
            table_info_json,
            fmt::format("select * from default.t_111 where col_datetime > cast_string_datetime('{}')", datetime));
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 5);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(R"json({{"op":"greater","col":"col_datetime","value":"{}"}})json", origin_time_stamp));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), fmt::format("5: [{}, 18446744073709551615]", origin_time_stamp + 1));
    }

    {
        // Greater between Date col and Datetime literal
        auto rs_operator = generateRsOperator(
            table_info_json,
            fmt::format("select * from default.t_111 where col_date > cast_string_datetime('{}')", datetime));
        EXPECT_EQ(rs_operator->name(), "greater");
        EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
        EXPECT_EQ(rs_operator->getColumnIDs()[0], 6);
        EXPECT_EQ(
            rs_operator->toDebugString(),
            fmt::format(R"json({{"op":"greater","col":"col_date","value":"{}"}})json", origin_time_stamp));
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), fmt::format("6: [{}, 18446744073709551615]", origin_time_stamp + 1));
    }
}
CATCH

TEST_F(FilterParserTest, DecimalColumn)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":5,"name":{"L":"col_decimal","O":"col_decimal"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":2,"Elems":null,"Flag":4097,"Flen":9,"Tp":246}},
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_int","O":"col_int"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";

    auto expect_rs_operator = [&](const String & query, const String & expected_name) {
        auto rs_operator = generateRsOperator(table_info_json, query);
        EXPECT_EQ(rs_operator->name(), expected_name) << rs_operator->toDebugString();
        if (expected_name != "unsupported")
        {
            EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
            EXPECT_EQ(rs_operator->getColumnIDs()[0], 5);
        }
    };

    const TiDB::TableInfo table_info(table_info_json, NullspaceID);
    const auto decimal_col = buildColumnRefExpr(table_info.columns[0], /*column_index*/ 0);
    const auto int_col = buildColumnRefExpr(table_info.columns[1], /*column_index*/ 1);
    const auto decimal_123 = buildDecimalLiteralExpr(Decimal64(123), /*precision*/ 9, /*scale*/ 2);
    const auto decimal_456 = buildDecimalLiteralExpr(Decimal64(456), /*precision*/ 9, /*scale*/ 2);

    auto expect_dag_rs_operator = [&](const tipb::Expr & expr, const String & expected_name) {
        google::protobuf::RepeatedPtrField<tipb::Expr> conditions;
        conditions.Add()->CopyFrom(expr);
        auto rs_operator = parseConditions(table_info_json, conditions);
        EXPECT_EQ(rs_operator->name(), expected_name) << rs_operator->toDebugString();
        if (expected_name != "unsupported")
        {
            EXPECT_EQ(rs_operator->getColumnIDs().size(), 1);
            EXPECT_EQ(rs_operator->getColumnIDs()[0], 5);
        }
    };

    expect_dag_rs_operator(buildScalarFuncExpr(tipb::ScalarFuncSig::GTDecimal, {decimal_col, decimal_123}), "greater");
    expect_dag_rs_operator(buildScalarFuncExpr(tipb::ScalarFuncSig::EQDecimal, {decimal_col, decimal_123}), "equal");
    expect_dag_rs_operator(
        buildScalarFuncExpr(tipb::ScalarFuncSig::InDecimal, {decimal_col, decimal_123, decimal_456}),
        "in");
    expect_dag_rs_operator(
        buildScalarFuncExpr(tipb::ScalarFuncSig::InDecimal, {decimal_col, decimal_123, constructNULLLiteralTiExpr()}),
        "in");
    expect_dag_rs_operator(
        buildScalarFuncExpr(tipb::ScalarFuncSig::NullEQDecimal, {decimal_col, constructNULLLiteralTiExpr()}),
        "isnull");

    expect_dag_rs_operator(
        buildScalarFuncExpr(tipb::ScalarFuncSig::GTDecimal, {decimal_col, constructInt64LiteralTiExpr(1)}),
        "unsupported");
    expect_dag_rs_operator(buildScalarFuncExpr(tipb::ScalarFuncSig::GTDecimal, {int_col, decimal_123}), "unsupported");

    expect_rs_operator("select * from default.t_111 where col_decimal > 1", "unsupported");
    expect_rs_operator("select * from default.t_111 where col_decimal = 1", "unsupported");
    expect_rs_operator("select * from default.t_111 where col_decimal in (1, 2)", "unsupported");
    expect_rs_operator("select * from default.t_111 where col_decimal is null", "isnull");
}
CATCH

// Test cases for unsupported column type
TEST_F(FilterParserTest, UnsupportedColumnType)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":1,"name":{"L":"col_1","O":"col_1"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":254}},
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_2","O":"col_2"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}},
        {"comment":"","default":null,"default_bit":null,"id":3,"name":{"L":"col_3","O":"col_3"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":5}},
        {"comment":"","default":null,"default_bit":null,"id":5,"name":{"L":"col_5","O":"col_5"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":1,"Elems":null,"Flag":4097,"Flen":9,"Tp":0}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;

    {
        // Greater between col and literal (not supported since the type of col_3 is floating point)
        auto rs_operator
            = generateRsOperator(table_info_json, "select * from default.t_111 where col_3 > 1234568.890123");
        EXPECT_EQ(rs_operator->name(), "unsupported");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // Greater between col and literal (not supported since the type of col_1 is string)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where col_1 > '123'");
        EXPECT_EQ(rs_operator->name(), "unsupported");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }

    {
        // Not with literal (not supported since Not only support when child is ColumnExpr)
        auto rs_operator = generateRsOperator(table_info_json, "select * from default.t_111 where not 1");
        EXPECT_EQ(rs_operator->name(), "unsupported");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }
}
CATCH

// Test cases for not satisfy `column` `op` `literal`
TEST_F(FilterParserTest, ComplicatedFilters)
try
{
    const String table_info_json = R"json({
    "cols":[
        {"comment":"","default":null,"default_bit":null,"id":1,"name":{"L":"col_1","O":"col_1"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":254}},
        {"comment":"","default":null,"default_bit":null,"id":2,"name":{"L":"col_2","O":"col_2"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}},
        {"comment":"","default":null,"default_bit":null,"id":3,"name":{"L":"col_3","O":"col_3"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":5}},
        {"comment":"","default":null,"default_bit":null,"id":5,"name":{"L":"col_5","O":"col_5"},"offset":-1,"origin_default":null,"state":0,"type":{"Charset":null,"Collate":null,"Decimal":0,"Elems":null,"Flag":4097,"Flen":0,"Tp":8}}
    ],
    "pk_is_handle":false,"index_info":[],"is_common_handle":false,
    "name":{"L":"t_111","O":"t_111"},"partition":null,
    "comment":"Mocked.","id":30,"schema_version":-1,"state":0,"tiflash_replica":{"Count":0},"update_timestamp":1636471547239654
})json";

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;

    for (const auto & test_case : Strings{
             "select * from default.t_111 where col_2 = col_5", // col and col
             "select * from default.t_111 where 666 = 666", // literal and literal
             "select * from default.t_111 where bitand(col_2, 1) > 100",
             "select * from default.t_111 where col_2 > bitand(100, 1)",
             "select * from default.t_111 where 100 < bitand(col_2, 1)",
             "select * from default.t_111 where bitand(100,1) < col_2",
             "select * from default.t_111 where round_int(col_2) < 1",
             "select * from default.t_111 where bitand(col_2, 1) = col_5",
             "select * from default.t_111 where bitor(bitand(col_2, 1), col_2) > col_5",
         })
    {
        auto rs_operator = generateRsOperator(table_info_json, test_case);
        EXPECT_EQ(rs_operator->name(), "unsupported");
        auto sets = rs_operator->buildSets(used_indexes);
        EXPECT_TRUE(sets != nullptr);
        EXPECT_EQ(sets->toDebugString(), "Unsupported");
    }
}
CATCH

} // namespace DB::tests
