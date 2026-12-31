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

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <DataStreams/SizeLimits.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/Set.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Collation/Collator.h>
#include <gtest/gtest.h>

namespace DB::tests
{
namespace
{
constexpr auto cast_func_name = "tidb_cast";

DataTypePtr createEnumType(std::initializer_list<std::pair<String, Int16>> values)
{
    return std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values(values));
}

ColumnWithTypeAndName createEnumColumn(const DataTypePtr & type, std::initializer_list<Int16> values)
{
    auto col = ColumnVector<Int16>::create();
    for (const auto value : values)
        col->insert(value);
    return {std::move(col), type, "enum_col"};
}

ColumnWithTypeAndName createCastTypeConstColumn(String type_name)
{
    return createConstColumn<String>(1, type_name);
}

ColumnWithTypeAndName createEnumArrayColumn(const DataTypePtr & enum_type, const std::vector<std::vector<Int16>> & rows)
{
    auto data = ColumnVector<Int16>::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto value : row)
            data->insert(value);
        offsets->insert(data->size());
    }
    ColumnPtr data_ptr = std::move(data);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {ColumnArray::create(data_ptr, offsets_ptr), std::make_shared<DataTypeArray>(enum_type), "enum_array"};
}

ColumnWithTypeAndName createStringArrayColumn(const std::vector<std::vector<String>> & rows)
{
    auto data = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto & value : row)
            data->insertData(value.data(), value.size());
        offsets->insert(data->size());
    }
    ColumnPtr data_ptr = std::move(data);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(data_ptr, offsets_ptr),
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()),
        "string_array"};
}

ColumnWithTypeAndName createNullableEnumArrayColumn(
    const DataTypePtr & enum_type,
    const std::vector<std::vector<Int16>> & rows)
{
    auto data = ColumnVector<Int16>::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto value : row)
            data->insert(value);
        offsets->insert(data->size());
    }
    ColumnPtr nested = std::move(data);
    ColumnPtr null_map = ColumnUInt8::create(nested->size(), 0);
    ColumnPtr nullable_nested = ColumnNullable::create(nested, null_map);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(nullable_nested, offsets_ptr),
        std::make_shared<DataTypeArray>(makeNullable(enum_type)),
        "nullable_enum_array"};
}

ColumnWithTypeAndName createNullableStringArrayColumn(const std::vector<std::vector<String>> & rows)
{
    auto data = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto & value : row)
            data->insertData(value.data(), value.size());
        offsets->insert(data->size());
    }
    ColumnPtr nested = std::move(data);
    ColumnPtr null_map = ColumnUInt8::create(nested->size(), 0);
    ColumnPtr nullable_nested = ColumnNullable::create(nested, null_map);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(nullable_nested, offsets_ptr),
        std::make_shared<DataTypeArray>(makeNullable(std::make_shared<DataTypeString>())),
        "nullable_string_array"};
}

ColumnWithTypeAndName createEnumTupleArrayColumn(
    const DataTypePtr & enum_type,
    const std::vector<std::vector<Int16>> & rows)
{
    auto data = ColumnVector<Int16>::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto value : row)
            data->insert(value);
        offsets->insert(data->size());
    }
    ColumnPtr data_ptr = std::move(data);
    Columns tuple_columns{data_ptr};
    ColumnPtr tuple_column = ColumnTuple::create(tuple_columns);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(tuple_column, offsets_ptr),
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(DataTypes{enum_type})),
        "enum_tuple_array"};
}

ColumnWithTypeAndName createStringTupleArrayColumn(const std::vector<std::vector<String>> & rows)
{
    auto data = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto & value : row)
            data->insertData(value.data(), value.size());
        offsets->insert(data->size());
    }
    ColumnPtr data_ptr = std::move(data);
    Columns tuple_columns{data_ptr};
    ColumnPtr tuple_column = ColumnTuple::create(tuple_columns);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(tuple_column, offsets_ptr),
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(DataTypes{std::make_shared<DataTypeString>()})),
        "string_tuple_array"};
}

ColumnWithTypeAndName createEnumTupleColumn(const DataTypePtr & enum_type, std::initializer_list<Int16> values)
{
    auto data = ColumnVector<Int16>::create();
    for (const auto value : values)
        data->insert(value);
    ColumnPtr data_ptr = std::move(data);
    Columns tuple_columns{data_ptr};
    return {ColumnTuple::create(tuple_columns), std::make_shared<DataTypeTuple>(DataTypes{enum_type}), "enum_tuple"};
}

ColumnWithTypeAndName createStringTupleColumn(std::initializer_list<String> values)
{
    auto data = ColumnString::create();
    for (const auto & value : values)
        data->insertData(value.data(), value.size());
    ColumnPtr data_ptr = std::move(data);
    Columns tuple_columns{data_ptr};
    return {
        ColumnTuple::create(tuple_columns),
        std::make_shared<DataTypeTuple>(DataTypes{std::make_shared<DataTypeString>()}),
        "string_tuple"};
}

ColumnWithTypeAndName createFixedStringArrayColumn(const std::vector<std::vector<String>> & rows)
{
    auto data = ColumnFixedString::create(1);
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto & row : rows)
    {
        for (const auto & value : row)
            data->insertData(value.data(), value.size());
        offsets->insert(data->size());
    }
    ColumnPtr data_ptr = std::move(data);
    ColumnPtr offsets_ptr = std::move(offsets);
    return {
        ColumnArray::create(data_ptr, offsets_ptr),
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeFixedString>(1)),
        "fixed_string_array"};
}
} // namespace

class TestEnumFunctions : public DB::tests::FunctionTest
{
};

TEST_F(TestEnumFunctions, CastEnumToString)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    /// The invalid value 0 and values without a corresponding element are converted to "".
    ASSERT_COLUMN_EQ(
        createColumn<String>({"a", "b", "", ""}),
        executeFunction(
            cast_func_name,
            {createEnumColumn(enum_type, {1, 2, 0, 9}), createCastTypeConstColumn("String")}));
}

TEST_F(TestEnumFunctions, CastEnumToNumber)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    ASSERT_COLUMN_EQ(
        createColumn<Int64>({1, 2, 0}),
        executeFunction(cast_func_name, {createEnumColumn(enum_type, {1, 2, 0}), createCastTypeConstColumn("Int64")}));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1.0, 2.0, 0.0}),
        executeFunction(
            cast_func_name,
            {createEnumColumn(enum_type, {1, 2, 0}), createCastTypeConstColumn("Float64")}));
}

TEST_F(TestEnumFunctions, CastStringToEnum)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    /// An unknown name is converted to the invalid enum value 0, which is the same as TiDB.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {1, 3, 0}),
        executeFunction(
            cast_func_name,
            {createColumn<String>({"a", "c", "unknown"}), createCastTypeConstColumn(enum_type->getName())}));
}

TEST_F(TestEnumFunctions, CastNumericStringToEnum)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    /// TiDB's ParseEnum falls back to parsing the string as a number when no element matches.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {2, 3, 0, 1, 0}),
        executeFunction(
            cast_func_name,
            {createColumn<String>({"2", "0x3", "4", "a", "unknown"}),
             createCastTypeConstColumn(enum_type->getName())}));
}

TEST_F(TestEnumFunctions, CastNumberToEnum)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    /// An out-of-range number is converted to the invalid enum value 0.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {1, 3, 0, 0}),
        executeFunction(
            cast_func_name,
            {createColumn<Int64>({1, 3, 4, -1}), createCastTypeConstColumn(enum_type->getName())}));
}

TEST_F(TestEnumFunctions, CastFloatToEnumOverflow)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}, {"c", 3}});
    /// Values >= 2^63 must not reach std::llround; they are out of enum range and become 0.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {1, 2, 0, 0, 0}),
        executeFunction(
            cast_func_name,
            {createColumn<Float64>({1.0, 2.0, 9223372036854775808.0, 1e19, 18446744073709551616.0}),
             createCastTypeConstColumn(enum_type->getName())}));
}

TEST_F(TestEnumFunctions, CastNumberToNonContiguousEnum)
{
    const auto enum_type = createEnumType({{"a", 10}, {"b", 20}});
    /// Valid numbers are the enum's defined values, not the range 1..element_count.
    /// The DAG field type only carries element names and assumes contiguous 1..N values,
    /// so use the raw function path to cover a non-contiguous enum definition.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {10, 20, 0, 0, 0}),
        executeFunction(
            cast_func_name,
            ColumnsWithTypeAndName{
                createColumn<Int64>({10, 20, 1, 0, 30}),
                createCastTypeConstColumn(enum_type->getName())},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, CastEnumToEnum)
{
    const auto from_type = createEnumType({{"a", 1}, {"b", 2}});
    const auto to_type = createEnumType({{"b", 1}, {"a", 2}});
    /// The value is converted by the element name, not the value.
    ASSERT_COLUMN_EQ(
        createEnumColumn(to_type, {2, 1}),
        executeFunction(
            cast_func_name,
            {createEnumColumn(from_type, {1, 2}), createCastTypeConstColumn(to_type->getName())}));
}

TEST_F(TestEnumFunctions, GenericCastEnumToEnumPreservesInvalidValue)
{
    const auto from_type = createEnumType({{"a", 1}});
    const auto to_type = createEnumType({{"", 1}, {"a", 2}});
    /// Generic CAST and tidb_cast both keep the source invalid enum value 0.
    ASSERT_COLUMN_EQ(
        createEnumColumn(to_type, {0, 2}),
        executeFunction(
            "CAST",
            ColumnsWithTypeAndName{createEnumColumn(from_type, {0, 1}), createCastTypeConstColumn(to_type->getName())},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, CastEnumToEnumPreservesInvalidValue)
{
    const auto from_type = createEnumType({{"a", 1}});
    const auto to_type = createEnumType({{"", 1}, {"a", 2}});
    /// The invalid enum value 0 stays 0 even if the target enum has an element named "".
    ASSERT_COLUMN_EQ(
        createEnumColumn(to_type, {0, 2}),
        executeFunction(
            cast_func_name,
            {createEnumColumn(from_type, {0, 1}), createCastTypeConstColumn(to_type->getName())}));
}

TEST_F(TestEnumFunctions, CastEnumToEnumWithNumericElementName)
{
    const auto from_type = createEnumType({{"2", 1}});
    const auto to_type = createEnumType({{"a", 1}, {"b", 2}});
    /// TiDB's ParseEnum falls back to parsing the source element name as a number.
    ASSERT_COLUMN_EQ(
        createEnumColumn(to_type, {2}),
        executeFunction(
            cast_func_name,
            {createEnumColumn(from_type, {1}), createCastTypeConstColumn(to_type->getName())}));
}

TEST_F(TestEnumFunctions, CompareEnumWithString)
{
    const auto enum_type = createEnumType({{"z", 1}, {"a", 2}});
    /// Enums are compared by the element name instead of the value.
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({0}),
        executeFunction("less", {createEnumColumn(enum_type, {1}), createConstColumn<String>(1, "a")}));
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("greater", {createEnumColumn(enum_type, {1}), createConstColumn<String>(1, "a")}));
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("equals", {createEnumColumn(enum_type, {2}), createConstColumn<String>(1, "a")}));
    /// An unknown element name can be compared as a string as well.
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("less", {createEnumColumn(enum_type, {2}), createConstColumn<String>(1, "b")}));
}

TEST_F(TestEnumFunctions, CompareEnumWithStringWithCollation)
{
    const auto enum_type = createEnumType({{"Fish", 1}, {"a", 2}});
    const auto * collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    /// The element name is compared with the collation, so "fish" equals "Fish".
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("equals", {createEnumColumn(enum_type, {1}), createConstColumn<String>(1, "fish")}, collator));
}

TEST_F(TestEnumFunctions, CompareEnumWithEnum)
{
    const auto left_type = createEnumType({{"x", 1}, {"y", 2}});
    const auto right_type = createEnumType({{"y", 1}, {"x", 2}});
    /// Enum values are compared by the names, so left is "x" and right is "y".
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("less", {createEnumColumn(left_type, {1}), createEnumColumn(right_type, {1})}));
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("equals", {createEnumColumn(left_type, {2}), createEnumColumn(right_type, {1})}));
}

TEST_F(TestEnumFunctions, CompareEnumWithNumber)
{
    const auto enum_type = createEnumType({{"z", 1}, {"a", 2}});
    /// An enum is compared with a number by its value.
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("equals", {createEnumColumn(enum_type, {1}), createColumn<Int64>({1})}));
    ASSERT_COLUMN_EQ(
        createColumn<UInt8>({1}),
        executeFunction("less", {createEnumColumn(enum_type, {1}), createColumn<Int64>({2})}));
}

TEST_F(TestEnumFunctions, NativeInSetSkipsUnknownEnumName)
{
    const auto enum_type = createEnumType({{"a", 1}, {"b", 2}});
    auto node = std::make_shared<ASTExpressionList>();
    node->children.push_back(std::make_shared<ASTLiteral>(Field(String("a"))));
    node->children.push_back(std::make_shared<ASTLiteral>(Field(String("unknown"))));

    Set set{SizeLimits{}};
    set.createFromAST({enum_type}, node, *context, false);

    auto enum_col = ColumnVector<Int16>::create();
    enum_col->insert(0);
    enum_col->insert(1);
    enum_col->insert(2);
    Block block;
    block.insert({std::move(enum_col), enum_type, "e"});
    auto res = set.execute(block, false);
    const auto * data = typeid_cast<const ColumnUInt8 *>(res.get());
    ASSERT_NE(data, nullptr);
    ASSERT_EQ(data->size(), 3);
    EXPECT_EQ((*data)[0].safeGet<UInt64>(), 0);
    EXPECT_EQ((*data)[1].safeGet<UInt64>(), 1);
    EXPECT_EQ((*data)[2].safeGet<UInt64>(), 0);
}

TEST_F(TestEnumFunctions, IfWithDifferentEnumBranches)
{
    const auto left_type = createEnumType({{"x", 1}, {"y", 2}});
    const auto right_type = createEnumType({{"y", 1}, {"x", 2}});
    /// `if` is not a DAG function (TiDB pushes `multiIf`), so use the raw function path.
    ASSERT_COLUMN_EQ(
        createColumn<String>({"x", "y"}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumColumn(left_type, {1, 1}),
                createEnumColumn(right_type, {1, 1})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithDifferentEnumArrays)
{
    const auto left_type = createEnumType({{"x", 1}, {"y", 2}});
    const auto right_type = createEnumType({{"y", 1}, {"x", 2}});
    /// Different enum arrays have the common type Array(String), so enum elements must be
    /// materialized to element names before the array dispatch.
    ASSERT_COLUMN_EQ(
        createStringArrayColumn({{"x"}, {"y", "x"}}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumArrayColumn(left_type, {{1}, {1, 2}}),
                createEnumArrayColumn(right_type, {{1}, {1, 2}})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithConstEnumArrayAndStringArray)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    auto enum_array = createEnumArrayColumn(enum_type, {{1, 2}});
    enum_array.column = ColumnConst::create(enum_array.column, 2);
    ASSERT_COLUMN_EQ(
        createStringArrayColumn({{"x", "y"}, {"a"}}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{createColumn<UInt8>({1, 0}), enum_array, createStringArrayColumn({{"a"}, {"a"}})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithConstNullableEnumAndStringBranches)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    auto enum_data = ColumnVector<Int16>::create();
    enum_data->insert(1);
    ColumnPtr enum_data_ptr = std::move(enum_data);
    ColumnPtr null_map = ColumnUInt8::create(1, 0);
    ColumnPtr nullable_enum = ColumnNullable::create(enum_data_ptr, null_map);
    ColumnPtr const_nullable_enum = ColumnConst::create(nullable_enum, 2);
    /// The converted constant must be materialized because downstream nullable handlers
    /// don't recognize ColumnConst(ColumnNullable).
    ASSERT_COLUMN_EQ(
        createNullableColumn<String>({"x", "hello"}, {0, 0}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                {const_nullable_enum, makeNullable(enum_type), "enum_col"},
                createColumn<String>({"hello", "hello"})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithConstNullableStringAndEnumBranch)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    auto string_data = ColumnString::create();
    string_data->insertData("hello", 5);
    ColumnPtr string_data_ptr = std::move(string_data);
    ColumnPtr null_map = ColumnUInt8::create(1, 0);
    ColumnPtr nullable_string = ColumnNullable::create(string_data_ptr, null_map);
    ColumnPtr const_nullable_string = ColumnConst::create(nullable_string, 2);
    /// The constant nullable String branch already matches the inferred Nullable(String)
    /// type and must still be materialized for downstream nullable handlers.
    ASSERT_COLUMN_EQ(
        createNullableColumn<String>({"hello", "y"}, {0, 0}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                {const_nullable_string, makeNullable(std::make_shared<DataTypeString>()), "str_col"},
                createEnumColumn(enum_type, {1, 2})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithNullableConditionAndEnumBranch)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    /// A nullable condition makes the inferred result type Nullable(String), which must
    /// still trigger the enum branch conversion.
    ASSERT_COLUMN_EQ(
        createNullableColumn<String>({"x", "hello"}, {0, 0}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createNullableColumn<UInt8>({1, 0}, {0, 0}),
                createEnumColumn(enum_type, {1, 1}),
                createColumn<String>({"hello", "hello"})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithNullableEnumArrayAndStringArray)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    /// Array(Nullable(Enum)) and Array(String) infer Array(Nullable(String)), so the
    /// non-nullable string branch must also be promoted to nullable elements.
    ASSERT_COLUMN_EQ(
        createNullableStringArrayColumn({{"x"}, {"a"}}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createNullableEnumArrayColumn(enum_type, {{1}, {1}}),
                createStringArrayColumn({{"a"}, {"a"}})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithEnumTupleAndStringTuple)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    /// A Tuple(Enum) branch must be converted to element names when the result is Tuple(String).
    ASSERT_COLUMN_EQ(
        createStringTupleColumn({"x", "a"}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumTupleColumn(enum_type, {1, 1}),
                createStringTupleColumn({"a", "a"})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithEnumTupleArrays)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    /// Tuple elements nested in enum arrays must be converted to element names as well.
    ASSERT_COLUMN_EQ(
        createStringTupleArrayColumn({{"x"}, {"a"}}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumTupleArrayColumn(enum_type, {{1}, {1}}),
                createStringTupleArrayColumn({{"a"}, {"a"}})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithEnumArrayAndFixedStringArray)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    /// Array(Enum) and Array(FixedString) infer Array(String), so the FixedString branch
    /// must be converted to String elements as well.
    ASSERT_COLUMN_EQ(
        createStringArrayColumn({{"x"}, {"a"}}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumArrayColumn(enum_type, {{1}, {1}}),
                createFixedStringArrayColumn({{"a"}, {"a"}})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithEnumAndStringBranches)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    ASSERT_COLUMN_EQ(
        createColumn<String>({"x", "hello"}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumColumn(enum_type, {1, 1}),
                createColumn<String>({"hello", "hello"})},
            nullptr,
            true));
}

TEST_F(TestEnumFunctions, IfWithSameEnumType)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {1, 2}),
        executeFunction(
            "if",
            ColumnsWithTypeAndName{
                createColumn<UInt8>({1, 0}),
                createEnumColumn(enum_type, {1, 1}),
                createEnumColumn(enum_type, {2, 2})},
            nullptr,
            true));
}

} // namespace DB::tests
