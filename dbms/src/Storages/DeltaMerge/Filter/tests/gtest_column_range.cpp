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

#include <Storages/DeltaMerge/Filter/ColumnRange.h>
#include <Storages/DeltaMerge/Filter/RSOperator.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <gtest/gtest.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace DB::DM::tests
{
namespace
{
ColumnRangePtr valueRange(ColumnID column_id, IndexID index_id, const String & type_name)
{
    auto set = IntegerSet::createValueSet(DB::tests::typeFromString(type_name), {Field(static_cast<Int64>(1))});
    RUNTIME_CHECK(set);
    return SingleColumnRange::create(column_id, index_id, set);
}

void expectColumnMismatch(const std::function<ColumnRangePtr()> & build)
{
    try
    {
        build();
        FAIL() << "different columns sharing one index_id should be rejected";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS) << e.message();
    }
}
} // namespace

TEST(ColumnRangeMergeTest, SameColumnRangesStillMerge)
{
    const ColumnID column_id = 10;
    const IndexID index_id = 1;
    const auto type = DB::tests::typeFromString("Int64");
    auto greater = IntegerSet::createGreaterRangeSet(type, Field(static_cast<Int64>(1)), /*not_included=*/true);
    auto less = IntegerSet::createLessRangeSet(type, Field(static_cast<Int64>(10)), /*not_included=*/true);
    RUNTIME_CHECK(greater && less);

    auto merged = AndColumnRange::create(
        {SingleColumnRange::create(column_id, index_id, greater),
         SingleColumnRange::create(column_id, index_id, less)});
    const auto * single = dynamic_cast<const SingleColumnRange *>(merged.get());
    ASSERT_NE(single, nullptr);
    ASSERT_EQ(single->column_id, column_id);
    ASSERT_EQ(single->index_id, index_id);

    auto unioned = OrColumnRange::create(
        {SingleColumnRange::create(column_id, index_id, greater),
         SingleColumnRange::create(column_id, index_id, less)});
    const auto * union_single = dynamic_cast<const SingleColumnRange *>(unioned.get());
    ASSERT_NE(union_single, nullptr);
    ASSERT_EQ(union_single->column_id, column_id);
    ASSERT_EQ(union_single->index_id, index_id);
}

TEST(ColumnRangeMergeTest, RejectsDifferentColumnsSharingIndexId)
{
    const IndexID index_id = 7;
    expectColumnMismatch([&] {
        return AndColumnRange::create({valueRange(1, index_id, "Int8"), valueRange(2, index_id, "Int64")});
    });
    expectColumnMismatch([&] {
        return OrColumnRange::create({valueRange(1, index_id, "Int8"), valueRange(2, index_id, "Int64")});
    });
    expectColumnMismatch([&] {
        return AndColumnRange::create({valueRange(1, index_id, "Int64"), valueRange(2, index_id, "Int64")});
    });
    expectColumnMismatch([&] {
        return OrColumnRange::create({valueRange(1, index_id, "Int64"), valueRange(2, index_id, "Int64")});
    });
}

// Creating an inverted index on a hidden column is not supported today, and inverted
// indexes themselves are not a publicly supported feature. This test covers the
// null-type path only as defensive code.
TEST(ColumnRangeMergeTest, NullColumnTypeDoesNotBuildIntegerSet)
{
    const Field value(static_cast<Int64>(1));
    ASSERT_EQ(IntegerSet::createValueSet(nullptr, {value}), nullptr);
    ASSERT_EQ(IntegerSet::createLessRangeSet(nullptr, value, /*not_included=*/true), nullptr);
    ASSERT_EQ(IntegerSet::createGreaterRangeSet(nullptr, value, /*not_included=*/true), nullptr);

    const ColumnID stored_column_id = 10;
    const IndexID index_id = 1;
    Attr stored{.col_name = "a", .col_id = stored_column_id, .type = DB::tests::typeFromString("Int64")};
    Attr missing{.col_name = "", .col_id = -3, .type = nullptr};

    google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> used_indexes;
    auto * inverted = used_indexes.Add();
    inverted->set_index_type(tipb::ColumnarIndexType::TypeInverted);
    inverted->mutable_inverted_query_info()->set_index_id(index_id);
    inverted->mutable_inverted_query_info()->set_column_id(stored_column_id);

    auto missing_range = createEqual(missing, value)->buildSets(used_indexes);
    ASSERT_EQ(missing_range->type, ColumnRangeType::Unsupported);

    auto merged = createAnd({createEqual(stored, value), createEqual(missing, value)})->buildSets(used_indexes);
    size_t searches = 0;
    const auto search = [&](const SingleColumnRangePtr & single) {
        ++searches;
        EXPECT_EQ(single->column_id, stored_column_id);
        EXPECT_EQ(single->index_id, index_id);
        return std::make_shared<BitmapFilter>(std::initializer_list<UInt8>{1, 0});
    };
    // The indexed column still prunes, while the unsupported predicate is retained for inversion.
    EXPECT_EQ(merged->check(search, 2)->toDebugString(), "10");
    EXPECT_EQ(searches, 1);
    EXPECT_EQ(merged->invert()->check(search, 2)->toDebugString(), "11");
    EXPECT_EQ(searches, 1);
}
namespace
{
// index_id 1 behaves like a DMFile that has no local index for it, which is what
// InvertedIndexReaderFromDMFile::load returns at ReaderFromDMFile.cpp:75-77.
// index_id 2 and 3 return distinct bitmaps so logicalOr / logicalAnd results
// stay distinguishable.
BitmapFilterPtr searchOrNull(const SingleColumnRangePtr & single)
{
    if (single->index_id == 1)
        return nullptr;
    if (single->index_id == 2)
        return std::make_shared<BitmapFilter>(std::initializer_list<UInt8>{1, 0});
    return std::make_shared<BitmapFilter>(std::initializer_list<UInt8>{0, 1});
}
} // namespace

// A child that cannot be evaluated makes the whole disjunction unknown. Returning
// the surviving branch instead makes the bitmap too narrow, and the bitmap is
// applied as a row filter (BitmapFilterBlockInputStream.cpp:43-47), so rows are
// silently dropped.
TEST(ColumnRangeCheckTest, OrWithUnknownChildStaysUnknown)
{
    auto unknown_first = std::make_shared<OrColumnRange>(ColumnRanges{
        valueRange(10, 1, "Int64"),
        valueRange(20, 2, "Int64"),
    });
    EXPECT_EQ(unknown_first->check(searchOrNull, 2), nullptr);

    auto unknown_last = std::make_shared<OrColumnRange>(ColumnRanges{
        valueRange(20, 2, "Int64"),
        valueRange(10, 1, "Int64"),
    });
    EXPECT_EQ(unknown_last->check(searchOrNull, 2), nullptr);
}

// The production shape. tryOptimize pushes every SingleColumnRange child before
// the non-single ones (ColumnRange.cpp:184-189), so an unknown SingleColumnRange
// is guaranteed to be evaluated before the nested And, and the And's result then
// overwrites the unknown one.
TEST(ColumnRangeCheckTest, OrWithUnknownNestedChildStaysUnknown)
{
    auto and_child = std::make_shared<AndColumnRange>(ColumnRanges{
        valueRange(20, 2, "Int64"),
        valueRange(30, 3, "Int64"),
    });
    auto or_range = std::make_shared<OrColumnRange>(ColumnRanges{
        valueRange(10, 1, "Int64"),
        and_child,
    });
    EXPECT_EQ(or_range->check(searchOrNull, 2), nullptr);
}

// create() runs tryOptimize, which rebuilds children as merged singles first
// and non-singles afterwards (ColumnRange.cpp:184-189). Passing the nested And
// before the missing-index Single still evaluates the unknown Single first.
TEST(ColumnRangeCheckTest, OrCreatedWithNestedAndAndUnknownSingleStaysUnknown)
{
    auto and_child = AndColumnRange::create({
        valueRange(20, 2, "Int64"),
        valueRange(30, 3, "Int64"),
    });
    ASSERT_EQ(and_child->type, ColumnRangeType::And);

    auto or_range = OrColumnRange::create({
        and_child,
        valueRange(10, 1, "Int64"),
    });
    ASSERT_EQ(or_range->type, ColumnRangeType::Or);
    // tryOptimize places the merged SingleColumnRange before the nested And.
    // The And's own child order comes from an unordered_map, so only the
    // Single-before-And order is asserted here.
    const auto debug = or_range->toDebugString();
    EXPECT_EQ(debug.find("Or[10:"), 0);
    EXPECT_LT(debug.find("10:"), debug.find("And["));
    EXPECT_EQ(or_range->check(searchOrNull, 2), nullptr);
}

// A child that cannot be evaluated must not narrow an intersection, so it is
// skipped and the remaining branches still apply.
TEST(ColumnRangeCheckTest, AndSkipsUnknownChild)
{
    auto unknown_last = std::make_shared<AndColumnRange>(ColumnRanges{
        valueRange(20, 2, "Int64"),
        valueRange(10, 1, "Int64"),
    });
    auto result_unknown_last = unknown_last->check(searchOrNull, 2);
    ASSERT_NE(result_unknown_last, nullptr);
    EXPECT_EQ(result_unknown_last->toDebugString(), "10");

    auto unknown_first = std::make_shared<AndColumnRange>(ColumnRanges{
        valueRange(10, 1, "Int64"),
        valueRange(20, 2, "Int64"),
    });
    auto result_unknown_first = unknown_first->check(searchOrNull, 2);
    ASSERT_NE(result_unknown_first, nullptr);
    EXPECT_EQ(result_unknown_first->toDebugString(), "10");
}

TEST(ColumnRangeCheckTest, AllChildrenUnknownStaysUnknown)
{
    auto or_range = std::make_shared<OrColumnRange>(ColumnRanges{
        valueRange(10, 1, "Int64"),
        valueRange(11, 1, "Int64"),
    });
    EXPECT_EQ(or_range->check(searchOrNull, 2), nullptr);

    auto and_range = std::make_shared<AndColumnRange>(ColumnRanges{
        valueRange(10, 1, "Int64"),
        valueRange(11, 1, "Int64"),
    });
    EXPECT_EQ(and_range->check(searchOrNull, 2), nullptr);
}

TEST(ColumnRangeCheckTest, KnownChildrenKeepLogicalSemantics)
{
    auto or_range = std::make_shared<OrColumnRange>(ColumnRanges{
        valueRange(20, 2, "Int64"),
        valueRange(30, 3, "Int64"),
    });
    auto or_result = or_range->check(searchOrNull, 2);
    ASSERT_NE(or_result, nullptr);
    EXPECT_EQ(or_result->toDebugString(), "11"); // {1,0} | {0,1}

    auto and_range = std::make_shared<AndColumnRange>(ColumnRanges{
        valueRange(20, 2, "Int64"),
        valueRange(30, 3, "Int64"),
    });
    auto and_result = and_range->check(searchOrNull, 2);
    ASSERT_NE(and_result, nullptr);
    EXPECT_EQ(and_result->toDebugString(), "00"); // {1,0} & {0,1}
}

// Goes through create(), so tryOptimize runs. The child order is unspecified
// there, but an unknown child must keep the disjunction unknown whatever the
// order is.
TEST(ColumnRangeCheckTest, OrCreatedFromMergedSinglesStaysUnknown)
{
    auto merged = OrColumnRange::create({
        valueRange(10, 1, "Int64"),
        valueRange(20, 2, "Int64"),
    });
    EXPECT_EQ(merged->check(searchOrNull, 2), nullptr);
}
} // namespace DB::DM::tests
