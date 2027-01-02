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

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/MyTime.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDecimal.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeMyDate.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/Buffer/WriteBuffer.h>
#include <Storages/DeltaMerge/DeltaMergeHelpers.h>
#include <Storages/DeltaMerge/Index/MinMaxIndex.h>
#include <Storages/DeltaMerge/Index/RoughCheck.h>

#include <algorithm>
#include <cassert>
#include <string_view>

namespace DB::DM
{

static constexpr size_t NONE_EXIST = std::numeric_limits<size_t>::max();

namespace details
{
template <typename T>
ALWAYS_INLINE const auto & minMaxColumnData(const IColumn & column)
{
    if constexpr (IsDecimal<T>)
        return assert_cast<const ColumnDecimal<T> &>(column).getData();
    else
        return toColumnVectorData<T>(column);
}

// Calculate the min max value only for the **not deleted** values in the column.
inline std::pair<size_t, size_t> minmax(
    const IColumn & column,
    const ColumnVector<UInt8> * del_mark,
    size_t offset,
    size_t limit)
{
    const auto * del_mark_data = (!del_mark) ? nullptr : &(del_mark->getData());

    size_t batch_min_idx = NONE_EXIST;
    size_t batch_max_idx = NONE_EXIST;

    for (size_t i = offset; i < offset + limit; ++i)
    {
        // del_mark_data == nullptr || (del_mark_data != nullptr && (*del_mark_data)[i] != 0)
        if (!del_mark_data || !(*del_mark_data)[i])
        {
            if (batch_min_idx == NONE_EXIST || column.compareAt(i, batch_min_idx, column, -1) < 0)
                batch_min_idx = i;
            if (batch_max_idx == NONE_EXIST || column.compareAt(batch_max_idx, i, column, -1) < 0)
                batch_max_idx = i;
        }
    }

    return {batch_min_idx, batch_max_idx};
}

// Calculate the min max value only for the **not null** values and **not deleted** values in the nullable column.
inline std::pair<size_t, size_t> minmax(
    const IColumn & column,
    const ColumnVector<UInt8> * del_mark,
    const PaddedPODArray<UInt8> & null_mark,
    size_t offset,
    size_t limit)
{
    const auto * del_mark_data = (!del_mark) ? nullptr : &(del_mark->getData());

    size_t batch_min_idx = NONE_EXIST;
    size_t batch_max_idx = NONE_EXIST;

    for (size_t i = offset; i < offset + limit; ++i)
    {
        // (del_mark_data == nullptr || (del_mark_data != nullptr && (*del_mark_data)[i] != 0)) && (null_mark[i] == false)
        if ((!del_mark_data || !(*del_mark_data)[i]) && (!null_mark[i]))
        {
            if (batch_min_idx == NONE_EXIST || column.compareAt(i, batch_min_idx, column, -1) < 0)
                batch_min_idx = i;
            if (batch_max_idx == NONE_EXIST || column.compareAt(batch_max_idx, i, column, -1) < 0)
                batch_max_idx = i;
        }
    }

    return {batch_min_idx, batch_max_idx};
}

// Before v6.4.0, we used null as the minimum value.
// Since v6.4.0, we have excluded null when calculating the maximum and minimum values.
// If the minimum value is null, this minmax index is generated before v6.4.0.
// For compatibility, the filter result of the corresponding pack should be Some,
// and the upper layer will read the pack data to perform the filter calculation.
//
// TODO: avoid hitting this compatibility check when all the fields of a pack are null or deleted.
ALWAYS_INLINE bool minIsNull(const DB::ColumnUInt8 & null_map, size_t i)
{
    return null_map.getElement(i * 2);
}
} // namespace details

void MinMaxIndex::addPack(const IColumn & column, const ColumnVector<UInt8> * del_mark)
{
    auto size = column.size();
    bool has_null = false;

    size_t min_index;
    size_t max_index;


    if (column.isColumnNullable())
    {
        const auto * del_mark_data = (!del_mark) ? nullptr : &(del_mark->getData());

        const auto & nullable_column = static_cast<const ColumnNullable &>(column);
        const auto & null_mark_data = nullable_column.getNullMapColumn().getData();

        for (size_t i = 0; i < size; ++i)
        {
            if ((!del_mark_data || !(*del_mark_data)[i]) && null_mark_data[i])
            {
                has_null = true;
                break;
            }
        }

        if (has_null)
        {
            std::tie(min_index, max_index) = details::minmax(column, del_mark, null_mark_data, 0, column.size());
        }
    }

    if (!has_null)
    {
        std::tie(min_index, max_index) = details::minmax(column, del_mark, 0, column.size());
    }

    if (min_index != NONE_EXIST)
    {
        has_null_marks.push_back(has_null);
        has_value_marks.push_back(1);
        minmaxes->insertFrom(column, min_index);
        minmaxes->insertFrom(column, max_index);
    }
    else
    {
        has_null_marks.push_back(has_null);
        has_value_marks.push_back(0);
        minmaxes->insertDefault();
        minmaxes->insertDefault();
    }
}

void MinMaxIndex::write(const IDataType & type, WriteBuffer & buf)
{
    UInt64 size = has_null_marks.size();
    DB::writeIntBinary(size, buf);
    buf.write(reinterpret_cast<const char *>(has_null_marks.data()), sizeof(UInt8) * size);
    buf.write(reinterpret_cast<const char *>(has_value_marks.data()), sizeof(UInt8) * size);
    type.serializeBinaryBulkWithMultipleStreams(
        *minmaxes, //
        [&](const IDataType::SubstreamPath &) { return &buf; },
        0,
        size * 2,
        true,
        {});
}

MinMaxIndexPtr MinMaxIndex::read(const IDataType & type, ReadBuffer & buf, size_t bytes_limit)
{
    UInt64 size = 0;
    size_t buf_pos = buf.count();
    if (bytes_limit != 0)
    {
        DB::readIntBinary(size, buf);
    }
    PaddedPODArray<UInt8> has_null_marks(size);
    PaddedPODArray<UInt8> has_value_marks(size);
    auto minmaxes = type.createColumn();
    buf.read(reinterpret_cast<char *>(has_null_marks.data()), sizeof(UInt8) * size);
    buf.read(reinterpret_cast<char *>(has_value_marks.data()), sizeof(UInt8) * size);
    type.deserializeBinaryBulkWithMultipleStreams(
        *minmaxes, //
        [&](const IDataType::SubstreamPath &) { return &buf; },
        size * 2,
        0,
        true,
        {});
    size_t bytes_read = buf.count() - buf_pos;
    if (unlikely(bytes_read != bytes_limit))
    {
        throw DB::TiFlashException(
            Errors::DeltaTree::Internal,
            "Bad file format: expected read index content size: {} vs. actual: {}",
            bytes_limit,
            bytes_read);
    }
    return std::make_shared<MinMaxIndex>(std::move(has_null_marks), std::move(has_value_marks), std::move(minmaxes));
}

std::pair<Int64, Int64> MinMaxIndex::getIntMinMax(size_t pack_index) const
{
    return {minmaxes->getInt(pack_index * 2), minmaxes->getInt(pack_index * 2 + 1)};
}

std::pair<std::string, std::string> MinMaxIndex::getIntMinMaxOrNull(size_t pack_index) const
{
    std::string min, max;
    Field min_field, max_field;
    minmaxes->get(pack_index * 2, min_field);
    minmaxes->get(pack_index * 2 + 1, max_field);
    min = min_field.isNull() ? "null" : min_field.toString();
    max = max_field.isNull() ? "null" : max_field.toString();
    return {min, max};
}

std::pair<StringRef, StringRef> MinMaxIndex::getStringMinMax(size_t pack_index) const
{
    return {minmaxes->getDataAt(pack_index * 2), minmaxes->getDataAt(pack_index * 2 + 1)};
}

std::pair<UInt64, UInt64> MinMaxIndex::getUInt64MinMax(size_t pack_index) const
{
    return {minmaxes->get64(pack_index * 2), minmaxes->get64(pack_index * 2 + 1)};
}
std::pair<UInt64, UInt64> MinMaxIndex::getUInt64MinMax2(size_t pack_index) const
{
    return {minmaxes->getUInt(pack_index * 2), minmaxes->getUInt(pack_index * 2 + 1)};
}

MinMaxIndexPtr MinMaxIndex::withTimezone(
    size_t start_pack,
    size_t pack_count,
    const TimezoneInfo & timezone,
    std::vector<UInt8> & converted) const
{
    auto column = minmaxes->cut(start_pack * 2, pack_count * 2)->assumeMutable();
    auto * nullable = typeid_cast<ColumnNullable *>(column.get());
    auto & nested = nullable ? nullable->getNestedColumn() : *column;
    // SessionTimezone already gates on DataTypeMyDateTime. Keep a debug-only
    // assert here so release builds do not pay for a second type check.
    assert(typeid_cast<ColumnUInt64 *>(&nested));
    auto & data = static_cast<ColumnUInt64 &>(nested).getData();
    const auto timezone_name = timezone.is_name_based ? std::string_view{timezone.timezone_name} : std::string_view{};
    PaddedPODArray<UInt8> nulls;
    PaddedPODArray<UInt8> values;
    converted.assign(pack_count, false);
    for (size_t i = 0; i < pack_count; ++i)
    {
        nulls.push_back(has_null_marks[start_pack + i]);
        values.push_back(has_value_marks[start_pack + i]);
        if (!values.back() || (nullable && nullable->isNullAt(i * 2)))
            continue;
        UInt64 session_min;
        UInt64 session_max;
        if (!projectTimestampRange(
                timezone_name.data(),
                timezone_name.size(),
                timezone.timezone_offset,
                data[i * 2],
                data[i * 2 + 1],
                &session_min,
                &session_max))
            continue;
        data[i * 2] = session_min;
        data[i * 2 + 1] = session_max;
        converted[i] = true;
    }
    return std::make_shared<MinMaxIndex>(std::move(nulls), std::move(values), std::move(column));
}

template <typename T, typename IsValidPack>
RSResults MinMaxIndex::checkDecimalInImpl(
    const IColumn & column,
    size_t start_pack,
    size_t pack_count,
    const std::vector<Field> & values,
    const DataTypePtr & type,
    const IsValidPack & is_valid_pack,
    RSResult invalid_pack_result)
{
    RSResults results(pack_count, RSResult::None);
    const auto & minmaxes_data = details::minMaxColumnData<T>(column);
    std::vector<size_t> active_packs;
    active_packs.reserve(pack_count);
    for (size_t i = start_pack; i < start_pack + pack_count; ++i)
    {
        if (is_valid_pack(i))
            active_packs.push_back(i);
    }
    // Early exit on Some may skip a trailing NULL literal. Collect NULLs first so
    // the final result preserves its NULL flag, including when used by NOT IN.
    const bool has_null_value
        = std::any_of(values.begin(), values.end(), [](const Field & value) { return value.isNull(); });
    // Visit constants first so their type dispatch and scale alignment are outside the pack loop.
    for (const auto & value : values)
    {
        if (active_packs.empty())
            break;
        if (value.isNull())
            continue;
        details::withPreparedDecimalComparison<T>(value, type, [&](const auto & comparison) {
            size_t remaining_count = 0;
            for (const auto i : active_packs)
            {
                auto & result = results[i - start_pack];
                result = result
                    || RoughCheck::CheckEqual::check<T>(
                             comparison,
                             type,
                             minmaxes_data[i * 2],
                             minmaxes_data[i * 2 + 1]);
                // Some already means this pack may match, so further literals are unnecessary.
                // When min != max, CheckEqual cannot yield All. If an unsupported comparison
                // returns Some before a later All, retaining Some is conservative, even for NOT IN.
                if (!result.isUse())
                    active_packs[remaining_count++] = i;
            }
            active_packs.resize(remaining_count);
        });
    }
    for (size_t i = start_pack; i < start_pack + pack_count; ++i)
    {
        auto & result = results[i - start_pack];
        if (!is_valid_pack(i))
        {
            result = invalid_pack_result;
            continue;
        }
        if (has_null_value)
            result = result || RSResult::NoneNull;
        result = addNullIfHasNull(result, i);
    }
    return results;
}

template <typename T>
RSResults MinMaxIndex::checkNullableInImpl(
    const DB::ColumnNullable & column_nullable,
    const DB::ColumnUInt8 & null_map,
    size_t start_pack,
    size_t pack_count,
    const std::vector<Field> & values,
    const DataTypePtr & type)
{
    if constexpr (IsDecimal<T>)
        return checkDecimalInImpl<T>(
            *column_nullable.getNestedColumnPtr(),
            start_pack,
            pack_count,
            values,
            type,
            [&](size_t i) { return !details::minIsNull(null_map, i); },
            RSResult::SomeNull);

    RSResults results(pack_count, RSResult::SomeNull);
    const auto & minmaxes_data = details::minMaxColumnData<T>(*column_nullable.getNestedColumnPtr());
    for (size_t i = start_pack; i < start_pack + pack_count; ++i)
    {
        if (details::minIsNull(null_map, i))
            continue;
        auto min = minmaxes_data[i * 2];
        auto max = minmaxes_data[i * 2 + 1];
        auto value_result = RoughCheck::CheckIn::check<T>(values, type, min, max);
        results[i - start_pack] = addNullIfHasNull(value_result, i);
    }
    return results;
}

RSResults MinMaxIndex::checkNullableIn(
    size_t start_pack,
    size_t pack_count,
    const std::vector<Field> & values,
    const DataTypePtr & type)
{
    const auto & column_nullable = static_cast<const ColumnNullable &>(*minmaxes);
    const auto & null_map = column_nullable.getNullMapColumn();
    const auto * raw_type = type.get();

#define DISPATCH(TYPE)                                 \
    if (typeid_cast<const DataType##TYPE *>(raw_type)) \
        return checkNullableInImpl<TYPE>(column_nullable, null_map, start_pack, pack_count, values, type);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH_DECIMAL(FIELD_TYPE, DATA_TYPE)   \
    if (typeid_cast<const DATA_TYPE *>(raw_type)) \
        return checkNullableInImpl<FIELD_TYPE>(column_nullable, null_map, start_pack, pack_count, values, type);
    FOR_DECIMAL_TYPES(DISPATCH_DECIMAL)
#undef DISPATCH_DECIMAL
    if (typeid_cast<const DataTypeMyDateTime *>(raw_type) || typeid_cast<const DataTypeMyDate *>(raw_type))
    {
        // For DataTypeMyDateTime / DataTypeMyDate, simply compare them as comparing UInt64 is OK.
        // Check `struct MyTimeBase` for more details.
        return checkNullableInImpl<DataTypeMyTimeBase::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            values,
            type);
    }
    if (typeid_cast<const DataTypeString *>(raw_type))
    {
        const auto * string_column = checkAndGetColumn<ColumnString>(column_nullable.getNestedColumnPtr().get());
        const auto & chars = string_column->getChars();
        const auto & offsets = string_column->getOffsets();
        RSResults results(pack_count, RSResult::SomeNull);
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (details::minIsNull(null_map, i))
                continue;
            size_t pos = i * 2;
            size_t prev_offset = pos == 0 ? 0 : offsets[pos - 1];
            // todo use StringRef instead of String
            auto min = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            pos = i * 2 + 1;
            prev_offset = offsets[pos - 1];
            auto max = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            auto value_result = RoughCheck::CheckIn::check<String>(values, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
        return results;
    }
    // Should not happen, because TiDB use DataTypeMyDateTime and DataTypeMyDate
    if (typeid_cast<const DataTypeDate *>(raw_type))
    {
        return checkNullableInImpl<DataTypeDate::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            values,
            type);
    }
    if (typeid_cast<const DataTypeDateTime *>(raw_type))
    {
        return checkNullableInImpl<DataTypeDateTime::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            values,
            type);
    }
    return RSResults(pack_count, RSResult::SomeNull);
}

template <typename T>
RSResults MinMaxIndex::checkInImpl(
    size_t start_pack,
    size_t pack_count,
    const std::vector<Field> & values,
    const DataTypePtr & type)
{
    if constexpr (IsDecimal<T>)
        return checkDecimalInImpl<T>(
            *minmaxes,
            start_pack,
            pack_count,
            values,
            type,
            [&](size_t i) { return has_value_marks[i]; },
            RSResult::None);

    RSResults results(pack_count, RSResult::None);
    const auto & minmaxes_data = details::minMaxColumnData<T>(*minmaxes);
    for (size_t i = start_pack; i < start_pack + pack_count; ++i)
    {
        if (!has_value_marks[i])
            continue;
        auto min = minmaxes_data[i * 2];
        auto max = minmaxes_data[i * 2 + 1];
        auto value_result = RoughCheck::CheckIn::check<T>(values, type, min, max);
        results[i - start_pack] = addNullIfHasNull(value_result, i);
    }
    return results;
}

RSResults MinMaxIndex::checkIn(
    size_t start_pack,
    size_t pack_count,
    const std::vector<Field> & values,
    const DataTypePtr & type)
{
    const auto * raw_type = type.get();
    if (typeid_cast<const DataTypeNullable *>(raw_type))
    {
        return checkNullableIn(start_pack, pack_count, values, removeNullable(type));
    }
#define DISPATCH(TYPE)                                 \
    if (typeid_cast<const DataType##TYPE *>(raw_type)) \
        return checkInImpl<TYPE>(start_pack, pack_count, values, type);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH_DECIMAL(FIELD_TYPE, DATA_TYPE)   \
    if (typeid_cast<const DATA_TYPE *>(raw_type)) \
        return checkInImpl<FIELD_TYPE>(start_pack, pack_count, values, type);
    FOR_DECIMAL_TYPES(DISPATCH_DECIMAL)
#undef DISPATCH_DECIMAL
    if (typeid_cast<const DataTypeMyDateTime *>(raw_type) || typeid_cast<const DataTypeMyDate *>(raw_type))
    {
        // For DataTypeMyDateTime / DataTypeMyDate, simply compare them as comparing UInt64 is OK.
        // Check `struct MyTimeBase` for more details.
        return checkInImpl<DataTypeMyTimeBase::FieldType>(start_pack, pack_count, values, type);
    }
    if (typeid_cast<const DataTypeString *>(raw_type))
    {
        RSResults results(pack_count, RSResult::None);
        const auto * string_column = checkAndGetColumn<ColumnString>(minmaxes.get());
        const auto & chars = string_column->getChars();
        const auto & offsets = string_column->getOffsets();
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (!has_value_marks[i])
                continue;
            size_t pos = i * 2;
            size_t prev_offset = pos == 0 ? 0 : offsets[pos - 1];
            // todo use StringRef instead of String
            // When using String, we should use reinterpret_cast<const char *>(&chars[prev_offset]) instead of chars[prev_offset]
            // so that it will call constructor `constexpr basic_string( const CharT* s, const Allocator& alloc = Allocator())`
            // rather than `constexpr basic_string( size_type count, CharT ch, const Allocator& alloc = Allocator() );`
            auto min = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            pos = i * 2 + 1;
            prev_offset = offsets[pos - 1];
            auto max = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            auto value_result = RoughCheck::CheckIn::check<String>(values, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
        return results;
    }
    // Should not happen, because TiDB use DataTypeMyDateTime and DataTypeMyDate
    if (typeid_cast<const DataTypeDate *>(raw_type))
        return checkInImpl<DataTypeDate::FieldType>(start_pack, pack_count, values, type);
    if (typeid_cast<const DataTypeDateTime *>(raw_type))
        return checkInImpl<DataTypeDateTime::FieldType>(start_pack, pack_count, values, type);
    return RSResults(pack_count, RSResult::Some);
}

template <typename Op, typename T>
RSResults MinMaxIndex::checkCmpImpl(size_t start_pack, size_t pack_count, const Field & value, const DataTypePtr & type)
{
    RSResults results(pack_count, RSResult::None);
    const auto & minmaxes_data = details::minMaxColumnData<T>(*minmaxes);
    details::withPreparedDecimalComparison<T>(value, type, [&](const auto & comparison) {
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (!has_value_marks[i])
                continue;
            const auto & min = minmaxes_data[i * 2];
            const auto & max = minmaxes_data[i * 2 + 1];
            auto value_result = Op::template check<T>(comparison, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
    });
    return results;
}

template <typename Op>
RSResults MinMaxIndex::checkCmp(size_t start_pack, size_t pack_count, const Field & value, const DataTypePtr & type)
{
    if (value.isNull())
        return RSResults(
            pack_count,
            RSResult::NoneNull); // the result of any arithmetic comparison with NULL is also NULL

    const auto * raw_type = type.get();
    if (typeid_cast<const DataTypeNullable *>(raw_type))
        return checkNullableCmp<Op>(start_pack, pack_count, value, removeNullable(type));

#define DISPATCH(TYPE)                                 \
    if (typeid_cast<const DataType##TYPE *>(raw_type)) \
        return checkCmpImpl<Op, TYPE>(start_pack, pack_count, value, type);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH_DECIMAL(FIELD_TYPE, DATA_TYPE)   \
    if (typeid_cast<const DATA_TYPE *>(raw_type)) \
        return checkCmpImpl<Op, FIELD_TYPE>(start_pack, pack_count, value, type);
    FOR_DECIMAL_TYPES(DISPATCH_DECIMAL)
#undef DISPATCH_DECIMAL
    if (typeid_cast<const DataTypeMyDateTime *>(raw_type) || typeid_cast<const DataTypeMyDate *>(raw_type))
    {
        // For DataTypeMyDateTime / DataTypeMyDate, simply compare them as comparing UInt64 is OK.
        // Check `struct MyTimeBase` for more details.
        return checkCmpImpl<Op, DataTypeMyTimeBase::FieldType>(start_pack, pack_count, value, type);
    }
    if (typeid_cast<const DataTypeString *>(raw_type))
    {
        const auto * string_column = checkAndGetColumn<ColumnString>(minmaxes.get());
        const auto & chars = string_column->getChars();
        const auto & offsets = string_column->getOffsets();
        RSResults results(pack_count, RSResult::None);
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (!has_value_marks[i])
                continue;
            size_t pos = i * 2;
            size_t prev_offset = pos == 0 ? 0 : offsets[pos - 1];
            // todo use StringRef instead of String
            // When using String, we should use reinterpret_cast<const char *>(&chars[prev_offset]) instead of chars[prev_offset]
            // so that it will call constructor `constexpr basic_string( const CharT* s, const Allocator& alloc = Allocator())`
            // rather than `constexpr basic_string( size_type count, CharT ch, const Allocator& alloc = Allocator() );`
            auto min = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            pos = i * 2 + 1;
            prev_offset = offsets[pos - 1];
            auto max = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            auto value_result = Op::template check<String>(value, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
        return results;
    }
    // Should not happen, because TiDB use DataTypeMyDateTime and DataTypeMyDate
    if (typeid_cast<const DataTypeDate *>(raw_type))
        return checkCmpImpl<Op, DataTypeDate::FieldType>(start_pack, pack_count, value, type);
    if (typeid_cast<const DataTypeDateTime *>(raw_type))
        return checkCmpImpl<Op, DataTypeDateTime::FieldType>(start_pack, pack_count, value, type);
    return RSResults(pack_count, RSResult::Some);
}

template RSResults MinMaxIndex::checkCmp<RoughCheck::CheckEqual>(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type);
template RSResults MinMaxIndex::checkCmp<RoughCheck::CheckGreater>(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type);
template RSResults MinMaxIndex::checkCmp<RoughCheck::CheckGreaterEqual>(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type);

/// Rough-check `col <=> value` for a nullable column using per-pack min/max.
/// `value` must be non-null; `col <=> NULL` is handled by `checkIsNull` before reaching here.
///
/// Unlike `checkNullableCmp` (SQL `=`), null-safe equal treats `NULL <=> value` as definitely false
/// rather than unknown, so we never tag results with `has_null` (no `*Null` RSResult variants).
template <typename T>
RSResults MinMaxIndex::checkNullableNullEqualImpl(
    const DB::ColumnNullable & column_nullable,
    const DB::ColumnUInt8 & null_map,
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type)
{
    /// Default to Some: conservative when min/max cannot prove a tighter bound.
    RSResults results(pack_count, RSResult::Some);
    const auto & minmaxes_data = details::minMaxColumnData<T>(*column_nullable.getNestedColumnPtr());
    details::withPreparedDecimalComparison<T>(value, type, [&](const auto & comparison) {
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            /// Min slot is NULL on indexes built before v6.4.0. For a pure-NULL pack,
            /// `NULL <=> value` is false for every row, so the pack can be skipped.
            if (details::minIsNull(null_map, i))
            {
                if (has_null_marks[i] && !has_value_marks[i])
                    results[i - start_pack] = RSResult::None;
                continue;
            }

            const auto & min = minmaxes_data[i * 2];
            const auto & max = minmaxes_data[i * 2 + 1];
            auto value_result = RoughCheck::CheckEqual::check<T>(comparison, type, min, max);
            /// Non-null values may all equal `value`, but NULL rows still make `col <=> value` false.
            /// Downgrade All => Some so the pack is read and filtered row by row.
            if (has_null_marks[i] && value_result == RSResult::All)
                results[i - start_pack] = RSResult::Some;
            else
                results[i - start_pack] = value_result;
        }
    });
    return results;
}

RSResults MinMaxIndex::checkNullableNullEqual(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type)
{
    const auto & column_nullable = static_cast<const ColumnNullable &>(*minmaxes);
    const auto & null_map = column_nullable.getNullMapColumn();
    const auto * raw_type = type.get();

#define DISPATCH(TYPE)                                 \
    if (typeid_cast<const DataType##TYPE *>(raw_type)) \
        return checkNullableNullEqualImpl<TYPE>(column_nullable, null_map, start_pack, pack_count, value, type);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH_DECIMAL(FIELD_TYPE, DATA_TYPE)   \
    if (typeid_cast<const DATA_TYPE *>(raw_type)) \
        return checkNullableNullEqualImpl<FIELD_TYPE>(column_nullable, null_map, start_pack, pack_count, value, type);
    FOR_DECIMAL_TYPES(DISPATCH_DECIMAL)
#undef DISPATCH_DECIMAL
    if (typeid_cast<const DataTypeMyDateTime *>(raw_type) || typeid_cast<const DataTypeMyDate *>(raw_type))
    {
        // For DataTypeMyDateTime / DataTypeMyDate, simply compare them as comparing UInt64 is OK.
        // Check `struct MyTimeBase` for more details.
        return checkNullableNullEqualImpl<DataTypeMyTimeBase::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    if (typeid_cast<const DataTypeString *>(raw_type))
    {
        const auto * string_column = checkAndGetColumn<ColumnString>(column_nullable.getNestedColumnPtr().get());
        const auto & chars = string_column->getChars();
        const auto & offsets = string_column->getOffsets();
        RSResults results(pack_count, RSResult::Some);
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (details::minIsNull(null_map, i))
            {
                if (has_null_marks[i] && !has_value_marks[i])
                    results[i - start_pack] = RSResult::None;
                continue;
            }

            size_t pos = i * 2;
            size_t prev_offset = pos == 0 ? 0 : offsets[pos - 1];
            // todo use StringRef instead of String
            auto min = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            pos = i * 2 + 1;
            prev_offset = offsets[pos - 1];
            auto max = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            auto value_result = RoughCheck::CheckEqual::check<String>(value, type, min, max);
            if (has_null_marks[i] && value_result == RSResult::All)
                results[i - start_pack] = RSResult::Some;
            else
                results[i - start_pack] = value_result;
        }
        return results;
    }
    // Should not happen, because TiDB use DataTypeMyDateTime and DataTypeMyDate
    if (typeid_cast<const DataTypeDate *>(raw_type))
    {
        return checkNullableNullEqualImpl<DataTypeDate::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    if (typeid_cast<const DataTypeDateTime *>(raw_type))
    {
        return checkNullableNullEqualImpl<DataTypeDateTime::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    return RSResults(pack_count, RSResult::Some);
}

RSResults MinMaxIndex::checkNullEqual(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type)
{
    if (value.isNull())
        return checkIsNull(start_pack, pack_count);

    const auto * raw_type = type.get();
    if (typeid_cast<const DataTypeNullable *>(raw_type))
        return checkNullableNullEqual(start_pack, pack_count, value, removeNullable(type));

    return checkCmp<RoughCheck::CheckEqual>(start_pack, pack_count, value, type);
}

template <typename Op, typename T>
RSResults MinMaxIndex::checkNullableCmpImpl(
    const DB::ColumnNullable & column_nullable,
    const DB::ColumnUInt8 & null_map,
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type)
{
    RSResults results(pack_count, RSResult::SomeNull);
    const auto & minmaxes_data = details::minMaxColumnData<T>(*column_nullable.getNestedColumnPtr());
    details::withPreparedDecimalComparison<T>(value, type, [&](const auto & comparison) {
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (details::minIsNull(null_map, i))
                continue;
            const auto & min = minmaxes_data[i * 2];
            const auto & max = minmaxes_data[i * 2 + 1];
            auto value_result = Op::template check<T>(comparison, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
    });
    return results;
}

template <typename Op>
RSResults MinMaxIndex::checkNullableCmp(
    size_t start_pack,
    size_t pack_count,
    const Field & value,
    const DataTypePtr & type)
{
    const auto & column_nullable = static_cast<const ColumnNullable &>(*minmaxes);
    const auto & null_map = column_nullable.getNullMapColumn();
    const auto * raw_type = type.get();

#define DISPATCH(TYPE)                                 \
    if (typeid_cast<const DataType##TYPE *>(raw_type)) \
        return checkNullableCmpImpl<Op, TYPE>(column_nullable, null_map, start_pack, pack_count, value, type);
    FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH_DECIMAL(FIELD_TYPE, DATA_TYPE)   \
    if (typeid_cast<const DATA_TYPE *>(raw_type)) \
        return checkNullableCmpImpl<Op, FIELD_TYPE>(column_nullable, null_map, start_pack, pack_count, value, type);
    FOR_DECIMAL_TYPES(DISPATCH_DECIMAL)
#undef DISPATCH_DECIMAL
    if (typeid_cast<const DataTypeMyDateTime *>(raw_type) || typeid_cast<const DataTypeMyDate *>(raw_type))
    {
        // For DataTypeMyDateTime / DataTypeMyDate, simply compare them as comparing UInt64 is OK.
        // Check `struct MyTimeBase` for more details.
        return checkNullableCmpImpl<Op, DataTypeMyTimeBase::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    if (typeid_cast<const DataTypeString *>(raw_type))
    {
        const auto * string_column = checkAndGetColumn<ColumnString>(column_nullable.getNestedColumnPtr().get());
        const auto & chars = string_column->getChars();
        const auto & offsets = string_column->getOffsets();
        RSResults results(pack_count, RSResult::SomeNull);
        for (size_t i = start_pack; i < start_pack + pack_count; ++i)
        {
            if (details::minIsNull(null_map, i))
                continue;
            size_t pos = i * 2;
            size_t prev_offset = pos == 0 ? 0 : offsets[pos - 1];
            // todo use StringRef instead of String
            auto min = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            pos = i * 2 + 1;
            prev_offset = offsets[pos - 1];
            auto max = String(reinterpret_cast<const char *>(&chars[prev_offset]), offsets[pos] - prev_offset - 1);
            auto value_result = Op::template check<String>(value, type, min, max);
            results[i - start_pack] = addNullIfHasNull(value_result, i);
        }
        return results;
    }
    // Should not happen, because TiDB use DataTypeMyDateTime and DataTypeMyDate
    if (typeid_cast<const DataTypeDate *>(raw_type))
    {
        return checkNullableCmpImpl<Op, DataTypeDate::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    if (typeid_cast<const DataTypeDateTime *>(raw_type))
    {
        return checkNullableCmpImpl<Op, DataTypeDateTime::FieldType>(
            column_nullable,
            null_map,
            start_pack,
            pack_count,
            value,
            type);
    }
    return RSResults(pack_count, RSResult::SomeNull);
}

// If a pack only contains null marks and delete marks, checkIsNull will return RSResult::All.
// This is safe because MVCC will read the tag column and the deleted rows will be filtered out.
RSResults MinMaxIndex::checkIsNull(size_t start_pack, size_t pack_count)
{
    RSResults results(pack_count, RSResult::None);
    for (size_t i = start_pack; i < start_pack + pack_count; ++i)
    {
        if (has_null_marks[i])
        {
            results[i - start_pack] = has_value_marks[i] ? RSResult::Some : RSResult::All;
        }
    }
    return results;
}

RSResult MinMaxIndex::addNullIfHasNull(RSResult value_result, size_t i) const
{
    if (has_null_marks[i])
        value_result.setHasNull();
    return value_result;
}

MinMaxIndex::Cell MinMaxIndex::getCell(size_t pack_index) const
{
    Cell cell;
    if (has_null_marks[pack_index])
        cell.has_null = true;
    if (has_value_marks[pack_index])
    {
        cell.has_value = true;
        minmaxes->get(pack_index * 2, cell.min);
        minmaxes->get(pack_index * 2 + 1, cell.max);
    }
    return cell;
}
} // namespace DB::DM
