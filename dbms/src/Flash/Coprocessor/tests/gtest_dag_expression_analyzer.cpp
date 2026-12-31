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

#include <Columns/ColumnVector.h>
#include <Common/Exception.h>
#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGExpressionAnalyzer.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <TestUtils/AggregationTestUtils.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>
#include <fmt/format.h>

#include <limits>

namespace DB::ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
} // namespace DB::ErrorCodes

namespace DB::tests
{
namespace
{
DataTypePtr createEnumTestType(std::initializer_list<std::pair<String, Int8>> values)
{
    return std::make_shared<DataTypeEnum8>(DataTypeEnum8::Values(values));
}

ColumnWithTypeAndName createEnumTestColumn(const DataTypePtr & type, Int8 value, const String & name)
{
    auto column = ColumnVector<Int8>::create();
    column->insert(value);
    return ColumnWithTypeAndName(std::move(column), type, name);
}

tipb::Expr createEnumTestColumnRef(Int64 index, const tipb::FieldType & field_type)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ColumnRef);
    WriteBufferFromOwnString buffer;
    encodeDAGInt64(index, buffer);
    expr.set_val(buffer.releaseStr());
    *expr.mutable_field_type() = field_type;
    return expr;
}

template <typename F>
void expectBadRequest(F && action)
{
    try
    {
        action();
        FAIL() << "Expected a malformed request to be rejected";
    }
    catch (const TiFlashException & e)
    {
        EXPECT_TRUE(e.getError().is(Errors::Coprocessor::BadRequest)) << e.standardText();
    }
}

template <typename F>
void expectExceptionCode(int expected_code, F && action)
{
    try
    {
        action();
        FAIL() << "Expected an exception with code " << expected_code;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), expected_code) << e.displayText();
    }
}

/// Type acceptance of the test-only functions below, used to lock the enum argument
/// probing contract in DAGExpressionAnalyzer::applyFunction without depending on the
/// (evolving) type acceptance of real functions.
enum class EnumProbeBehavior
{
    AcceptEnum,
    AcceptStringOnly,
    AcceptInt64Only,
    AcceptStringAndInt64,
    AcceptNeither,
    ThrowLogicalError,
};

class EnumProbeMockBase : public IFunction
{
public:
    EnumProbeMockBase(String name_, EnumProbeBehavior behavior_)
        : mock_name(std::move(name_))
        , behavior(behavior_)
    {}

    String getName() const override { return mock_name; }
    size_t getNumberOfArguments() const override { return 1; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto arg_type = removeNullable(arguments[0]);
        bool accepted = false;
        switch (behavior)
        {
        case EnumProbeBehavior::AcceptEnum:
            accepted = arg_type->isEnum();
            break;
        case EnumProbeBehavior::AcceptStringOnly:
            accepted = arg_type->isString();
            break;
        case EnumProbeBehavior::AcceptInt64Only:
            accepted = arg_type->isInteger();
            break;
        case EnumProbeBehavior::AcceptStringAndInt64:
            accepted = arg_type->isString() || arg_type->isInteger();
            break;
        case EnumProbeBehavior::AcceptNeither:
            accepted = false;
            break;
        case EnumProbeBehavior::ThrowLogicalError:
            throw Exception("enum probe mock logical error", ErrorCodes::LOGICAL_ERROR);
        }
        if (!accepted)
            throw Exception(
                fmt::format("Illegal type {} of argument of function {}", arg_type->getName(), getName()),
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
        return std::make_shared<DataTypeString>();
    }

    void executeImpl(Block & block, const ColumnNumbers &, size_t result) const override
    {
        block.getByPosition(result).column
            = block.getByPosition(result).type->createColumnConst(block.rows(), String("x"));
    }

private:
    String mock_name;
    EnumProbeBehavior behavior;
};

struct EnumProbeAcceptEnum : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeAcceptEnum";
    EnumProbeAcceptEnum()
        : EnumProbeMockBase(name, EnumProbeBehavior::AcceptEnum)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeAcceptEnum>(); }
};

struct EnumProbeAcceptStringOnly : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeAcceptStringOnly";
    EnumProbeAcceptStringOnly()
        : EnumProbeMockBase(name, EnumProbeBehavior::AcceptStringOnly)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeAcceptStringOnly>(); }
};

struct EnumProbeAcceptInt64Only : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeAcceptInt64Only";
    EnumProbeAcceptInt64Only()
        : EnumProbeMockBase(name, EnumProbeBehavior::AcceptInt64Only)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeAcceptInt64Only>(); }
};

struct EnumProbeAcceptStringAndInt64 : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeAcceptStringAndInt64";
    EnumProbeAcceptStringAndInt64()
        : EnumProbeMockBase(name, EnumProbeBehavior::AcceptStringAndInt64)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeAcceptStringAndInt64>(); }
};

struct EnumProbeAcceptNeither : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeAcceptNeither";
    EnumProbeAcceptNeither()
        : EnumProbeMockBase(name, EnumProbeBehavior::AcceptNeither)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeAcceptNeither>(); }
};

struct EnumProbeThrowLogicalError : EnumProbeMockBase
{
    static constexpr auto name = "enumProbeThrowLogicalError";
    EnumProbeThrowLogicalError()
        : EnumProbeMockBase(name, EnumProbeBehavior::ThrowLogicalError)
    {}
    static FunctionPtr create(const Context &) { return std::make_shared<EnumProbeThrowLogicalError>(); }
};

/// The type the named function was actually built with, i.e. after enum materialization.
DataTypePtr getBuiltArgumentType(const ExpressionActionsPtr & actions, const String & func_name, size_t index = 0)
{
    for (const auto & action : actions->getActions())
    {
        if (action.type == ExpressionAction::APPLY_FUNCTION && action.function_builder->getName() == func_name)
            return action.function->getArgumentTypes().at(index);
    }
    return nullptr;
}
} // namespace

class DAGExpressionAnalyzerTest : public FunctionTest
{
public:
    static void SetUpTestCase()
    {
        FunctionTest::SetUpTestCase();
        AggregationTest::SetUpTestCase();
        // Register once per process: FunctionFactory rejects duplicate names, and
        // SetUpTestCase may run again under --gtest_repeat.
        static const bool registered = [] {
            auto & factory = FunctionFactory::instance();
            factory.registerFunction<EnumProbeAcceptEnum>();
            factory.registerFunction<EnumProbeAcceptStringOnly>();
            factory.registerFunction<EnumProbeAcceptInt64Only>();
            factory.registerFunction<EnumProbeAcceptStringAndInt64>();
            factory.registerFunction<EnumProbeAcceptNeither>();
            factory.registerFunction<EnumProbeThrowLogicalError>();
            return true;
        }();
        (void)registered;
    }
};

TEST_F(DAGExpressionAnalyzerTest, RejectsFinalProjectionOffsetsOutsideChildSchema)
{
    tipb::FieldType field_type;
    field_type.set_tp(TiDB::TypeLongLong);
    field_type.set_flag(TiDB::ColumnFlagNotNull);
    const std::vector<tipb::FieldType> schema(2, field_type);
    const std::vector<std::vector<Int32>>
        invalid_offsets{{-1}, {std::numeric_limits<Int32>::min()}, {1}, {std::numeric_limits<Int32>::max()}, {0, 1}};
    for (const auto & output_offsets : invalid_offsets)
    {
        SCOPED_TRACE(output_offsets.back());
        Block block({createColumn<Int64>({1}, "c0")});
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        expectBadRequest([&] { analyzer.buildFinalProjection(actions, schema, output_offsets, "", true); });
    }
}

TEST_F(DAGExpressionAnalyzerTest, RejectsFinalProjectionOffsetsOutsideRequiredSchema)
{
    tipb::FieldType field_type;
    field_type.set_tp(TiDB::TypeLongLong);
    field_type.set_flag(TiDB::ColumnFlagNotNull);
    for (size_t schema_size : {0, 1})
    {
        SCOPED_TRACE(schema_size);
        const std::vector<tipb::FieldType> schema(schema_size, field_type);
        Block block({createColumn<Int64>({1}, "c0"), createColumn<Int64>({2}, "c1")});
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        expectBadRequest(
            [&] { analyzer.buildFinalProjection(actions, schema, {static_cast<Int32>(schema_size)}, "", true); });
    }
}

TEST_F(DAGExpressionAnalyzerTest, FinalProjectionPreservesOutputOffsets)
{
    const std::vector<std::vector<Int32>> valid_offsets{{1}, {1, 0}, {1, 0, 1}};
    for (const auto & output_offsets : valid_offsets)
    {
        SCOPED_TRACE(output_offsets.size());
        for (bool need_cast : {false, true})
        {
            SCOPED_TRACE(need_cast);
            tipb::FieldType field_type;
            field_type.set_tp(need_cast ? TiDB::TypeDouble : TiDB::TypeLongLong);
            field_type.set_flag(TiDB::ColumnFlagNotNull);
            const std::vector<tipb::FieldType> schema(2, field_type);
            Block block({createColumn<Int64>({10, 11}, "c0"), createColumn<Int64>({20, 21}, "c1")});
            DAGExpressionAnalyzer analyzer(block, *context);
            auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
            auto aliases = analyzer.buildFinalProjection(actions, schema, output_offsets, "final_", true);
            actions->add(ExpressionAction::project(aliases));
            actions->execute(block);

            ASSERT_EQ(block.columns(), output_offsets.size());
            for (size_t i = 0; i < output_offsets.size(); ++i)
            {
                const Int64 value = (output_offsets[i] + 1) * 10;
                if (need_cast)
                    ASSERT_COLUMN_EQ(
                        createColumn<Float64>({static_cast<Float64>(value), static_cast<Float64>(value + 1)}),
                        block.getByPosition(i));
                else
                    ASSERT_COLUMN_EQ(createColumn<Int64>({value, value + 1}), block.getByPosition(i));
            }
        }
    }
}

TEST_F(DAGExpressionAnalyzerTest, RejectsLeftUTF8WithInvalidArgumentCount)
{
    for (int child_count : {0, 1, 3})
    {
        SCOPED_TRACE(child_count);
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::LeftUTF8);
        expr.mutable_field_type()->set_tp(TiDB::TypeString);
        expr.mutable_field_type()->set_flag(TiDB::ColumnFlagNotNull);
        if (child_count > 0)
            *expr.add_children() = constructStringLiteralTiExpr("中文abc");
        for (int i = 1; i < child_count; ++i)
            *expr.add_children() = constructInt64LiteralTiExpr(2);

        Block block;
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        expectBadRequest([&] { analyzer.getActions(expr, actions); });
    }
}

TEST_F(DAGExpressionAnalyzerTest, LeftUTF8WithTwoArguments)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ScalarFunc);
    expr.set_sig(tipb::ScalarFuncSig::LeftUTF8);
    expr.mutable_field_type()->set_tp(TiDB::TypeString);
    expr.mutable_field_type()->set_flag(TiDB::ColumnFlagNotNull);
    *expr.add_children() = constructStringLiteralTiExpr("中文abc");
    *expr.add_children() = constructInt64LiteralTiExpr(2);

    Block block({createColumn<UInt8>({0}, "dummy")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
    const auto result_name = analyzer.getActions(expr, actions);
    actions->execute(block);
    const auto & result = block.getByName(result_name).column;
    ASSERT_EQ(result->size(), 1);
    EXPECT_FIELD_EQ((*result)[0], Field(String("中文")));
}

TEST_F(DAGExpressionAnalyzerTest, RejectsInWithoutLeftOperand)
{
    for (auto sig :
         {tipb::ScalarFuncSig::InInt,
          tipb::ScalarFuncSig::InReal,
          tipb::ScalarFuncSig::InString,
          tipb::ScalarFuncSig::InDecimal,
          tipb::ScalarFuncSig::InTime,
          tipb::ScalarFuncSig::InDuration})
    {
        SCOPED_TRACE(tipb::ScalarFuncSig_Name(sig));
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);

        Block block;
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        expectBadRequest([&] { analyzer.getActions(expr, actions); });
        expectBadRequest([&] { exprToString(expr, {}); });
    }
}

TEST_F(DAGExpressionAnalyzerTest, InWithEmptyAndNonEmptySet)
{
    for (bool empty_set : {true, false})
    {
        SCOPED_TRACE(empty_set);
        tipb::Expr expr;
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::InInt);
        expr.mutable_field_type()->set_tp(TiDB::TypeTiny);
        expr.mutable_field_type()->set_flag(TiDB::ColumnFlagUnsigned | TiDB::ColumnFlagNotNull);
        *expr.add_children() = constructInt64LiteralTiExpr(1);
        if (!empty_set)
            *expr.add_children() = constructInt64LiteralTiExpr(1);

        Block block({createColumn<UInt8>({0}, "dummy")});
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        const auto result_name = analyzer.getActions(expr, actions);
        actions->execute(block);
        const auto & result = block.getByName(result_name).column;
        ASSERT_EQ(result->size(), 1);
        EXPECT_EQ(result->getUInt(0), empty_set ? 0 : 1);
        EXPECT_EQ(exprToString(expr, {}), empty_set ? "1 tidbIn ()" : "1 tidbIn (1)");
    }
}

TEST_F(DAGExpressionAnalyzerTest, RejectsGroupConcatWithoutValueAndSeparator)
{
    for (int child_count : {0, 1})
    {
        SCOPED_TRACE(child_count);
        for (bool has_order_by : {false, true})
        {
            SCOPED_TRACE(has_order_by);
            tipb::Aggregation aggregation;
            auto * expr = aggregation.add_agg_func();
            expr->set_tp(tipb::ExprType::GroupConcat);
            if (child_count == 1)
                *expr->add_children() = constructStringLiteralTiExpr(",");
            if (has_order_by)
                *expr->add_order_by()->mutable_expr() = constructInt64LiteralTiExpr(1);

            Block block;
            DAGExpressionAnalyzer analyzer(block, *context);
            auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
            AggregateDescriptions aggregate_descriptions;
            NamesAndTypes aggregated_columns;
            expectBadRequest(
                [&] { analyzer.buildAggFuncs(aggregation, actions, aggregate_descriptions, aggregated_columns); });
        }
    }
}

TEST_F(DAGExpressionAnalyzerTest, GroupConcatWithValueAndSeparator)
{
    for (bool has_order_by : {false, true})
    {
        SCOPED_TRACE(has_order_by);
        tipb::Aggregation aggregation;
        auto * expr = aggregation.add_agg_func();
        expr->set_tp(tipb::ExprType::GroupConcat);
        *expr->add_children() = constructStringLiteralTiExpr("value");
        *expr->add_children() = constructStringLiteralTiExpr(",");
        if (has_order_by)
            *expr->add_order_by()->mutable_expr() = constructInt64LiteralTiExpr(1);
        WriteBufferFromOwnString buffer;
        encodeDAGUInt64(1024, buffer);
        expr->set_val(buffer.releaseStr());

        Block block;
        DAGExpressionAnalyzer analyzer(block, *context);
        auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
        AggregateDescriptions aggregate_descriptions;
        NamesAndTypes aggregated_columns;
        analyzer.buildAggFuncs(aggregation, actions, aggregate_descriptions, aggregated_columns);
        ASSERT_EQ(aggregate_descriptions.size(), 1);
        EXPECT_EQ(aggregate_descriptions[0].argument_names.size(), 1);
        EXPECT_EQ(aggregated_columns.size(), 1);
    }
}

TEST_F(DAGExpressionAnalyzerTest, EnumComparisonUsesCollationOfExpression)
{
    /// 'B' < 'a' is false under utf8mb4_general_ci, but true when comparing bytes, so the
    /// result is wrong if the collation of the comparison expression is not passed to the
    /// comparison function.
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});

    tipb::FieldType enum_field_type;
    enum_field_type.set_tp(TiDB::TypeEnum);
    enum_field_type.set_collate(-TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    enum_field_type.add_elems("a");
    enum_field_type.add_elems("B");

    /// l = 'B' (2), r = 'a' (1)
    Block block({createEnumTestColumn(enum_type, 2, "l"), createEnumTestColumn(enum_type, 1, "r")});

    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ScalarFunc);
    expr.set_sig(tipb::ScalarFuncSig::LTString);
    *expr.add_children() = createEnumTestColumnRef(0, enum_field_type);
    *expr.add_children() = createEnumTestColumnRef(1, enum_field_type);
    expr.mutable_field_type()->set_tp(TiDB::TypeTiny);
    expr.mutable_field_type()->set_flag(TiDB::ColumnFlagUnsigned);
    expr.mutable_field_type()->set_collate(-TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);

    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
    const auto result_name = analyzer.getActions(expr, actions);
    actions->execute(block);
    const auto & result = block.getByName(result_name).column;
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ(result->getUInt(0), 0);
}

TEST_F(DAGExpressionAnalyzerTest, EnumUnsupportedCollationFallsBackToBinary)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});

    tipb::FieldType enum_field_type;
    enum_field_type.set_tp(TiDB::TypeEnum);
    /// 28 is gbk_chinese_ci, which is not implemented by TiFlash.
    enum_field_type.set_collate(28);
    enum_field_type.add_elems("a");
    enum_field_type.add_elems("B");

    Block block({createEnumTestColumn(enum_type, 2, "e")});
    tipb::Aggregation aggregation;
    auto * expr = aggregation.add_agg_func();
    expr->set_tp(tipb::ExprType::Count);
    *expr->add_children() = createEnumTestColumnRef(0, enum_field_type);

    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());
    AggregateDescriptions aggregate_descriptions;
    NamesAndTypes aggregated_columns;
    ASSERT_NO_THROW(analyzer.buildAggFuncs(aggregation, actions, aggregate_descriptions, aggregated_columns));
    ASSERT_EQ(aggregate_descriptions.size(), 1);
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbeKeepsNativeEnumArguments)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    analyzer.applyFunction(EnumProbeAcceptEnum::name, {"e"}, actions, nullptr);

    const auto arg_type = getBuiltArgumentType(actions, EnumProbeAcceptEnum::name);
    ASSERT_TRUE(arg_type);
    EXPECT_TRUE(arg_type->equals(*enum_type)) << arg_type->getName();
    // A function that natively accepts enum must not trigger any materialization cast.
    for (const auto & action : actions->getActions())
        EXPECT_FALSE(action.type == ExpressionAction::APPLY_FUNCTION && action.function_builder->getName() == "CAST");
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbeMaterializesToStringForStringContext)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    analyzer.applyFunction(EnumProbeAcceptStringOnly::name, {"e"}, actions, nullptr);

    const auto arg_type = getBuiltArgumentType(actions, EnumProbeAcceptStringOnly::name);
    ASSERT_TRUE(arg_type);
    EXPECT_TRUE(arg_type->isString()) << arg_type->getName();
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbeMaterializesToInt64ForNumericContext)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    analyzer.applyFunction(EnumProbeAcceptInt64Only::name, {"e"}, actions, nullptr);

    const auto arg_type = getBuiltArgumentType(actions, EnumProbeAcceptInt64Only::name);
    ASSERT_TRUE(arg_type);
    EXPECT_EQ(arg_type->getName(), "Int64");
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbeReportsFunctionErrorWhenNoFallbackAccepted)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    // Neither String nor Int64 is accepted: keep the enum argument and let the function
    // report its own type error instead of swallowing it.
    expectExceptionCode(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, [&] {
        analyzer.applyFunction(EnumProbeAcceptNeither::name, {"e"}, actions, nullptr);
    });
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbePrefersStringWhenBothAccepted)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    analyzer.applyFunction(EnumProbeAcceptStringAndInt64::name, {"e"}, actions, nullptr);

    // String is probed before Int64, so a function accepting both takes string semantics.
    const auto arg_type = getBuiltArgumentType(actions, EnumProbeAcceptStringAndInt64::name);
    ASSERT_TRUE(arg_type);
    EXPECT_TRUE(arg_type->isString()) << arg_type->getName();
}

TEST_F(DAGExpressionAnalyzerTest, EnumProbeRethrowsNonArgumentTypeError)
{
    const auto enum_type = createEnumTestType({{"a", 1}, {"B", 2}});
    Block block({createEnumTestColumn(enum_type, 2, "e")});
    DAGExpressionAnalyzer analyzer(block, *context);
    auto actions = std::make_shared<ExpressionActions>(block.getColumnsWithTypeAndName());

    // Errors other than ILLEGAL_TYPE_OF_ARGUMENT / BAD_ARGUMENTS must propagate, not be
    // mistaken for "enum unsupported".
    expectExceptionCode(ErrorCodes::LOGICAL_ERROR, [&] {
        analyzer.applyFunction(EnumProbeThrowLogicalError::name, {"e"}, actions, nullptr);
    });
}
} // namespace DB::tests
