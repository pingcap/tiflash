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
#include <DataStreams/SizeLimits.h>
#include <DataTypes/DataTypeEnum.h>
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

TEST_F(TestEnumFunctions, CastNumberToNonContiguousEnum)
{
    const auto enum_type = createEnumType({{"a", 10}, {"b", 20}});
    /// Valid numbers are the enum's defined values, not the range 1..element_count.
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {10, 20, 0, 0, 0}),
        executeFunction(
            cast_func_name,
            {createColumn<Int64>({10, 20, 1, 0, 30}), createCastTypeConstColumn(enum_type->getName())}));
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
    ASSERT_COLUMN_EQ(
        createColumn<String>({"x", "y"}),
        executeFunction(
            "if",
            {createColumn<UInt8>({1, 0}), createEnumColumn(left_type, {1, 1}), createEnumColumn(right_type, {1, 1})}));
}

TEST_F(TestEnumFunctions, IfWithEnumAndStringBranches)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    ASSERT_COLUMN_EQ(
        createColumn<String>({"x", "hello"}),
        executeFunction(
            "if",
            {createColumn<UInt8>({1, 0}),
             createEnumColumn(enum_type, {1, 1}),
             createColumn<String>({"hello", "hello"})}));
}

TEST_F(TestEnumFunctions, IfWithSameEnumType)
{
    const auto enum_type = createEnumType({{"x", 1}, {"y", 2}});
    ASSERT_COLUMN_EQ(
        createEnumColumn(enum_type, {1, 2}),
        executeFunction(
            "if",
            {createColumn<UInt8>({1, 0}), createEnumColumn(enum_type, {1, 1}), createEnumColumn(enum_type, {2, 2})}));
}

} // namespace DB::tests
