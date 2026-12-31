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

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnsNumber.h>
#include <Debug/TiFlashTestEnv.h>
#include <TestUtils/AggregationTestUtils.h>
#include <TestUtils/FunctionTestUtils.h>

namespace DB::tests
{
namespace
{
class UniqUpToTest : public AggregationTest
{
protected:
    static AggregateFunctionPtr getFunction(const DataTypes & types, const Array & params = {})
    {
        return AggregateFunctionFactory::instance().get(*TiFlashTestEnv::getContext(), "uniqUpTo", types, params);
    }

    static UInt64 result(ColumnAggregateFunction & states, size_t row)
    {
        auto output = ColumnUInt64::create();
        states.getAggregateFunction()->insertResultInto(states.getData()[row], *output, &states.createOrGetArena());
        return output->getData()[0];
    }
};

TEST_F(UniqUpToTest, MergeAndRoundTrip)
{
    const auto input = createColumn<UInt64>({1, 2, 2, 3, 4, 5, 6});
    const IColumn * columns[] = {input.column.get()};
    const auto func = getFunction({input.type});
    auto states = ColumnAggregateFunction::create(func);
    states->insertManyDefaults(2);
    auto * arena = &states->createOrGetArena();
    const auto & places = states->getData();
    func->addBatchSinglePlace(0, 2, places[0], columns, arena);
    func->addBatchSinglePlace(2, 4, places[1], columns, arena);

    // The two states share a value. Merging a restored copy should reach the default threshold exactly.
    const auto encoded = (*states)[0];
    ASSERT_EQ(encoded.safeGet<String>().size(), sizeof(UInt8) + 2 * sizeof(UInt64));
    states->insert(encoded);
    states->insertMergeFrom(*states, 1);
    EXPECT_EQ(result(*states, 2), 5);
    func->add(places[2], columns, 0, arena);
    EXPECT_EQ(result(*states, 2), 5);
    func->add(places[2], columns, 6, arena);
    EXPECT_EQ(result(*states, 2), 6);
    EXPECT_EQ(result(*states, 0), 2);
    EXPECT_EQ(result(*states, 1), 4);

    const auto overflow = (*states)[2];
    ASSERT_EQ(overflow.safeGet<String>().size(), sizeof(UInt8));
    states->insert(overflow);
    EXPECT_EQ(result(*states, 3), 6);
    EXPECT_THROW(states->insert(Field(encoded.safeGet<String>().substr(0, 1))), Exception);
}

TEST_F(UniqUpToTest, HashedValuesAndZeroThreshold)
{
    const auto text = createColumn<String>({"a", "a", "b", "a"});
    const auto id = createColumn<UInt8>({1, 1, 1, 2});
    const IColumn * columns[] = {text.column.get(), id.column.get()};
    const auto check = [&](const DataTypes & types, UInt64 threshold, UInt64 expected) {
        const auto func = getFunction(types, {threshold});
        EXPECT_EQ(func->sizeOfData(), sizeof(UInt8) + threshold * sizeof(UInt64));
        auto states = ColumnAggregateFunction::create(func);
        states->insertDefault();
        EXPECT_EQ(result(*states, 0), 0);
        func->addBatchSinglePlace(0, text.column->size(), states->getData()[0], columns, &states->createOrGetArena());
        states->insert((*states)[0]);
        EXPECT_EQ(result(*states, 1), expected);
    };
    check({text.type}, 2, 2);
    check({text.type, id.type}, 3, 3);
    check({text.type}, 0, 1);
}
} // namespace
} // namespace DB::tests
