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

#include <AggregateFunctions/AggregateFunctionSum.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDecimal.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <TestUtils/AggregationTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TestUtils/mockExecutor.h>
#include <TiDB/Collation/Collator.h>

#include <tuple>
#include <vector>

namespace DB
{
namespace tests
{

class ExecutorAggFuncReturnTypeTestRunner : public DB::tests::AggregationTest
{
public:
    template <typename T>
    ::testing::AssertionResult testSumOnPartialResult()
    {
        for (size_t nullable = 0; nullable <= 1; ++nullable)
        {
            PrecType max_precision = maxDecimalPrecision<T>();
            std::vector<std::pair<PrecType, ScaleType>> cases{
                {max_precision, 0},
                {max_precision - 1, 1},
                {max_precision - 2, 2},
                {max_precision - 3, 3},
            };

            for (const auto & p : cases)
            {
                PrecType precision = p.first;
                ScaleType scale = p.second;
                std::shared_ptr<DataTypeDecimal<T>> input_nested_type_ptr
                    = std::make_shared<DataTypeDecimal<T>>(precision, scale);
                std::shared_ptr<DataTypeDecimal<T>> expect_output_nested_type_ptr
                    = std::make_shared<DataTypeDecimal<T>>(precision, scale);
                DataTypePtr input_type_ptr = nullable == 0
                    ? static_cast<DataTypePtr>(input_nested_type_ptr)
                    : static_cast<DataTypePtr>(std::make_shared<DataTypeNullable>(input_nested_type_ptr));
                DataTypePtr expect_output_type_ptr = nullable == 0
                    ? static_cast<DataTypePtr>(expect_output_nested_type_ptr)
                    : static_cast<DataTypePtr>(std::make_shared<DataTypeNullable>(expect_output_nested_type_ptr));
                auto result
                    = checkAggReturnType(NameSumOnPartialResult::name, {input_type_ptr}, expect_output_type_ptr);
                if (result)
                    continue;
                return result;
            }
        }

        return ::testing::AssertionSuccess();
    }

    UInt64 evalCountAgg(const String & agg_name, const DataTypePtr & data_type, const std::vector<Field> & values)
    {
        AggregateFunctionPtr agg_ptr = getCountAgg(agg_name, data_type);
        auto data_col = data_type->createColumn();
        for (const auto & value : values)
            data_col->insert(value);

        Arena arena;
        auto * place = arena.alignedAlloc(agg_ptr->sizeOfData(), agg_ptr->alignOfData());
        agg_ptr->create(place);
        const IColumn * cols[] = {data_col.get()};
        for (size_t i = 0; i < values.size(); ++i)
            agg_ptr->add(place, cols, i, &arena);

        auto result_col = agg_ptr->getReturnType()->createColumn();
        agg_ptr->insertResultInto(place, *result_col, &arena);
        agg_ptr->destroy(place);
        return typeid_cast<const ColumnUInt64 &>(*result_col).getData()[0];
    }

    AggregateFunctionPtr getCountAgg(const String & agg_name, const DataTypePtr & data_type)
    {
        return DB::AggregateFunctionFactory::instance().get(*TiFlashTestEnv::getContext(), agg_name, {data_type}, {});
    }

    template <typename T>
    Int64 evalMinMaxEnum(
        const String & agg_name,
        const DataTypePtr & enum_type,
        const std::vector<Int64> & values,
        const TiDB::TiDBCollatorPtr & collator)
    {
        auto agg_ptr
            = DB::AggregateFunctionFactory::instance().get(*TiFlashTestEnv::getContext(), agg_name, {enum_type}, {});
        TiDB::TiDBCollators collators;
        if (collator != nullptr)
            collators.push_back(collator);
        agg_ptr->setCollators(collators);

        auto data_col = ColumnVector<T>::create();
        for (const auto value : values)
            data_col->insert(static_cast<T>(value));

        Arena arena;
        auto * place = arena.alignedAlloc(agg_ptr->sizeOfData(), agg_ptr->alignOfData());
        agg_ptr->create(place);
        const IColumn * cols[] = {data_col.get()};
        for (size_t i = 0; i < values.size(); ++i)
            agg_ptr->add(place, cols, i, &arena);

        auto result_col = agg_ptr->getReturnType()->createColumn();
        agg_ptr->insertResultInto(place, *result_col, &arena);
        agg_ptr->destroy(place);
        return result_col->getInt(0);
    }
};

TEST_F(ExecutorAggFuncReturnTypeTestRunner, AggregationSum)
try
{
    // Test output type of the sum aggregation function which receives partial result
    ASSERT_TRUE(testSumOnPartialResult<Decimal32>());
    ASSERT_TRUE(testSumOnPartialResult<Decimal64>());
    ASSERT_TRUE(testSumOnPartialResult<Decimal128>());
    ASSERT_TRUE(testSumOnPartialResult<Decimal256>());
}
CATCH

TEST_F(ExecutorAggFuncReturnTypeTestRunner, AggregationMinMaxCount)
try
{
    auto int_type = std::make_shared<DataTypeInt64>();
    auto nullable_int_type = makeNullable(int_type);
    auto string_type = std::make_shared<DataTypeString>();
    const String long_min(128, 'a');
    const String long_max(128, 'z');

    ASSERT_FALSE(getCountAgg("max_count", int_type)->allocatesMemoryInArena());
    ASSERT_FALSE(getCountAgg("min_count", int_type)->allocatesMemoryInArena());
    ASSERT_TRUE(getCountAgg("max_count", string_type)->allocatesMemoryInArena());
    ASSERT_TRUE(getCountAgg("min_count", string_type)->allocatesMemoryInArena());

    ASSERT_EQ(
        evalCountAgg("max_count", int_type, {Field(Int64(1)), Field(Int64(3)), Field(Int64(3)), Field(Int64(2))}),
        2);
    ASSERT_EQ(
        evalCountAgg(
            "min_count",
            nullable_int_type,
            {Field(), Field(Int64(2)), Field(Int64(1)), Field(Int64(1)), Field()}),
        2);
    ASSERT_EQ(evalCountAgg("max_count", nullable_int_type, {Field(), Field(), Field()}), 0);
    ASSERT_EQ(evalCountAgg("min_count", nullable_int_type, {Field(), Field(), Field()}), 0);
    ASSERT_EQ(
        evalCountAgg(
            "max_count",
            string_type,
            {Field(long_min), Field(long_max), Field(long_max), Field(String("middle"))}),
        2);
    ASSERT_EQ(
        evalCountAgg(
            "min_count",
            string_type,
            {Field(long_max), Field(long_min), Field(String("middle")), Field(long_min)}),
        2);
}
CATCH

TEST_F(ExecutorAggFuncReturnTypeTestRunner, AggregationMinMaxEnumWithCollation)
try
{
    const auto enum8_type = std::make_shared<DataTypeEnum8>(DataTypeEnum8::Values{{"b", 1}, {"a", 2}, {"C", 3}});
    const auto enum16_type = std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"b", 1}, {"a", 2}, {"C", 3}});
    const auto * ci_collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    /// The enum values 1, 2, 3 correspond to the element names "b", "a", "C".
    const std::vector<Int64> values{1, 2, 3};

    /// Without a collator the element names are compared by bytes: "C" < "a" < "b".
    ASSERT_EQ(evalMinMaxEnum<Int8>("min", enum8_type, values, nullptr), 3);
    ASSERT_EQ(evalMinMaxEnum<Int8>("max", enum8_type, values, nullptr), 1);
    ASSERT_EQ(evalMinMaxEnum<Int16>("min", enum16_type, values, nullptr), 3);
    ASSERT_EQ(evalMinMaxEnum<Int16>("max", enum16_type, values, nullptr), 1);

    /// With utf8mb4_general_ci the element names are compared case-insensitively: "a" < "b" < "C".
    ASSERT_EQ(evalMinMaxEnum<Int8>("min", enum8_type, values, ci_collator), 2);
    ASSERT_EQ(evalMinMaxEnum<Int8>("max", enum8_type, values, ci_collator), 3);
    ASSERT_EQ(evalMinMaxEnum<Int16>("min", enum16_type, values, ci_collator), 2);
    ASSERT_EQ(evalMinMaxEnum<Int16>("max", enum16_type, values, ci_collator), 3);

    /// Window aggregates must use the same comparison.
    ASSERT_EQ(evalMinMaxEnum<Int8>("min_for_window", enum8_type, values, ci_collator), 2);
    ASSERT_EQ(evalMinMaxEnum<Int8>("max_for_window", enum8_type, values, ci_collator), 3);
}
CATCH

} // namespace tests
} // namespace DB
