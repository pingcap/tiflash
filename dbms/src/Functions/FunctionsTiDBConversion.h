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

#pragma once

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Common/FieldVisitors.h>
#include <Common/MyDuration.h>
#include <Common/MyTime.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeMyDate.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsConversion.h>
#include <Functions/FunctionsDateTime.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/castTypeToEither.h>
#include <IO/Buffer/ReadBufferFromMemory.h>
#include <IO/Buffer/WriteBufferFromVector.h>
#include <IO/Operators.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/ExpressionActions.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDBTypes.h>

#include <ext/collection_cast.h>
#include <ext/enumerate.h>
#include <ext/range.h>
#include <type_traits>


namespace DB
{
String trim(const StringRef & value);
namespace TiDBCast
{
UInt64 parseInteger(StringRef input, bool to_unsigned, bool in_union, DAGContext & dag);
Float64 parseReal(const ColumnString & column, size_t row, DAGContext & dag);

[[noreturn]] inline void throwNullToNonNullable()
{
    throw Exception{
        "Cannot convert NULL value to non-Nullable type",
        ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN};
}

/// Borrow the nested column and its NULL map for the lifetime of one CAST.
template <bool check_input_null>
struct Input
{
    explicit Input(const ColumnWithTypeAndName & arg)
        : nullable(checkAndGetColumn<ColumnNullable>(arg.column.get()))
        , column(nullable ? nullable->getNestedColumnPtr() : arg.column)
        , type(nullable ? static_cast<const DataTypeNullable &>(*arg.type).getNestedType() : arg.type)
        , null_map(nullable ? nullable->getNullMapData().data() : nullptr)
    {
        if constexpr (check_input_null)
            assert(nullable);
        else if (nullable && !mem_utils::memoryIsZero(null_map, column->size()))
            throwNullToNonNullable();
    }

    bool isNullAt(size_t i) const { return check_input_null && null_map[i]; }

    /// Use this only for casts that cannot turn a non-NULL input into NULL.
    /// The result can then share the input NULL map or use an all-zero map.
    /// Casts that can produce new NULLs need their own writable NULL map (see TiDBConvertToTime).
    void setResult(ColumnWithTypeAndName & result, ColumnPtr values) const
    {
        if constexpr (check_input_null)
            result.column = ColumnNullable::create(values, nullable->getNullMapColumnPtr());
        else if (result.type->isNullable())
            result.column = ColumnNullable::create(values, ColumnUInt8::create(values->size(), 0));
        else
            result.column = std::move(values);
    }

    const ColumnNullable * nullable;
    const ColumnPtr & column;
    const DataTypePtr & type;
    const UInt8 * null_map;
};
} // namespace TiDBCast

template <typename T>
void writeFloatTextNoExp(T x, WriteBuffer & buf);

enum CastError
{
    NONE = 0,
    TRUNCATED_ERR,
    OVERFLOW_ERR,
};

namespace
{
constexpr static Int64 pow10[] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000};
}

ALWAYS_INLINE inline size_t charLengthToByteLengthFromUTF8(const char * data, size_t length, size_t char_length)
{
    size_t ret = 0;
    for (size_t char_index = 0; char_index < char_length && ret < length; ++char_index)
    {
        uint8_t c = data[ret];
        if (c < 0x80)
            ret += 1;
        else if (c < 0xE0)
            ret += 2;
        else if (c < 0xF0)
            ret += 3;
        else
            ret += 4;
    }
    if unlikely (ret > length)
    {
        throw Exception(
            fmt::format(
                "Illegal utf8 byte sequence bytes: {} result_length: {} char_length: {}",
                length,
                ret,
                char_length),
            ErrorCodes::ILLEGAL_COLUMN);
    }
    return ret;
}

/// cast int/real/decimal/time as string
template <typename FromDataType, bool check_input_null>
struct TiDBConvertToString
{
    using FromFieldType = typename FromDataType::FieldType;

    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        bool,
        const tipb::FieldType & tp,
        const Context & context)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();
        bool need_padding = tp.tp() == TiDB::TypeString && tp.flen() > 0 && tp.collate() == TiDB::ITiDBCollator::BINARY;

        String padding_string;
        if (need_padding)
            padding_string.resize(tp.flen(), 0);

        const auto & type = static_cast<const FromDataType &>(*input.type);

        auto col_to = ColumnString::create();
        ColumnString::Chars_t & data_to = col_to->getChars();
        ColumnString::Offsets & offsets_to = col_to->getOffsets();
        const auto write_null = [&](size_t i, auto & buffer) {
            writeChar(0, buffer);
            offsets_to[i] = buffer.count();
        };

        if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            /// cast string as string
            const auto * col_from_string = checkAndGetColumn<ColumnString>(input.column.get());

            offsets_to.resize(size);

            WriteBufferFromVector<ColumnString::Chars_t> write_buffer(data_to);

            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                {
                    write_null(i, write_buffer);
                    continue;
                }
                const auto value = col_from_string->getDataAt(i);
                const size_t org_length = value.size;
                size_t byte_length = org_length;
                if (tp.flen() >= 0)
                {
                    byte_length = tp.flen();
                    if (tp.charset() == "utf8" || tp.charset() == "utf8mb4")
                        byte_length = charLengthToByteLengthFromUTF8(value.data, org_length, byte_length);
                    byte_length = std::min(byte_length, org_length);
                }
                if (byte_length < org_length)
                    context.getDAGContext()->handleTruncateError("Data Too Long");
                write_buffer.write(value.data, byte_length);
                if (need_padding && byte_length < static_cast<size_t>(tp.flen()))
                    write_buffer.write(padding_string.data(), tp.flen() - byte_length);
                writeChar(0, write_buffer);
                offsets_to[i] = write_buffer.count();
            }

            data_to.resize(write_buffer.count());
        }
        else if constexpr (IsDecimal<FromFieldType>)
        {
            /// cast decimal as string
            const auto * col_from = checkAndGetColumn<ColumnDecimal<FromFieldType>>(input.column.get());
            const typename ColumnDecimal<FromFieldType>::Container & vec_from = col_from->getData();
            ColumnString::Chars_t container_per_element;

            data_to.resize(size * decimal_max_prec + size);
            container_per_element.resize(decimal_max_prec);
            offsets_to.resize(size);

            WriteBufferFromVector<ColumnString::Chars_t> write_buffer(data_to);

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                {
                    write_null(i, write_buffer);
                    continue;
                }
                WriteBufferFromVector<ColumnString::Chars_t> element_write_buffer(container_per_element);
                FormatImpl<FromDataType>::execute(vec_from[i], element_write_buffer, &type, nullptr);
                size_t byte_length = element_write_buffer.count();
                if (tp.flen() >= 0)
                    byte_length = std::min(byte_length, tp.flen());
                if (byte_length < element_write_buffer.count())
                    context.getDAGContext()->handleTruncateError("Data Too Long");
                write_buffer.write(reinterpret_cast<char *>(container_per_element.data()), byte_length);
                if (need_padding && byte_length < static_cast<size_t>(tp.flen()))
                    write_buffer.write(padding_string.data(), tp.flen() - byte_length);
                writeChar(0, write_buffer);
                offsets_to[i] = write_buffer.count();
            }

            data_to.resize(write_buffer.count());
        }
        else if (const auto col_from = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get()))
        {
            /// cast int/real/time as string
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            ColumnString::Chars_t container_per_element;

            if constexpr (std::is_same_v<FromDataType, DataTypeMyDate>)
            {
                auto length = strlen("YYYY-MM-DD") + 1;
                data_to.resize(size * length);
                container_per_element.resize(length);
            }
            if constexpr (std::is_same_v<FromDataType, DataTypeMyDateTime>)
            {
                auto length = strlen("YYYY-MM-DD hh:mm:ss") + 1 + (type.getFraction() ? 0 : 1 + type.getFraction());
                data_to.resize(size * length);
                container_per_element.resize(length);
            }
            else
            {
                data_to.resize(size * 3);
                container_per_element.resize(3);
            }
            offsets_to.resize(size);

            WriteBufferFromVector<ColumnString::Chars_t> write_buffer(data_to);

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                {
                    write_null(i, write_buffer);
                    continue;
                }
                WriteBufferFromVector<ColumnString::Chars_t> element_write_buffer(container_per_element);
                if constexpr (std::is_floating_point_v<FromFieldType>)
                {
                    writeFloatTextNoExp(vec_from[i], element_write_buffer);
                }
                else
                {
                    FormatImpl<FromDataType>::execute(vec_from[i], element_write_buffer, &type, nullptr);
                }
                size_t byte_length = element_write_buffer.count();
                if (tp.flen() >= 0)
                    byte_length = std::min(byte_length, tp.flen());
                if (byte_length < element_write_buffer.count())
                    context.getDAGContext()->handleTruncateError("Data Too Long");
                write_buffer.write(reinterpret_cast<char *>(container_per_element.data()), byte_length);
                if (need_padding && byte_length < static_cast<size_t>(tp.flen()))
                    write_buffer.write(padding_string.data(), tp.flen() - byte_length);
                writeChar(0, write_buffer);
                offsets_to[i] = write_buffer.count();
            }

            data_to.resize(write_buffer.count());
        }
        else
            throw Exception(
                "Illegal column " + input.column->getName() + " of first argument of function tidb_cast",
                ErrorCodes::ILLEGAL_COLUMN);

        input.setResult(block.getByPosition(result), std::move(col_to));
    }
};

/// cast int/real/decimal/time/string as int
template <typename FromDataType, typename ToDataType, bool check_input_null>
struct TiDBConvertToInteger
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;
    static constexpr bool to_unsigned = std::is_unsigned_v<ToFieldType>;

    template <typename T>
    static std::tuple<T, CastError> toUInt(const StringRef & value)
    {
        static const T cut_off = std::numeric_limits<T>::max() / 10;
        if (value.data[0] == '-')
            return std::make_tuple(0, OVERFLOW_ERR);
        size_t pos = value.data[0] == '+' ? 1 : 0;
        T ret = 0;
        for (; pos < value.size; pos++)
        {
            if (ret > cut_off)
                /// overflow
                return std::make_tuple(std::numeric_limits<T>::max(), OVERFLOW_ERR);
            int next = value.data[pos] - '0';
            if (static_cast<T>(ret * 10 + next) < ret)
                /// overflow
                return std::make_tuple(std::numeric_limits<T>::max(), OVERFLOW_ERR);
            ret = ret * 10 + next;
        }

        return std::make_tuple(ret, NONE);
    }

    template <typename T>
    static std::tuple<T, CastError> toInt(const StringRef & value)
    {
        bool is_negative = false;
        UInt64 uint_value = 0;
        CastError err = NONE;
        if (value.data[0] == '-')
        {
            is_negative = true;
            StringRef uint_string(value.data + 1, value.size - 1);
            std::tie(uint_value, err) = toUInt<std::make_unsigned_t<T>>(uint_string);
        }
        else
        {
            std::tie(uint_value, err) = toUInt<std::make_unsigned_t<T>>(value);
        }
        if (err == OVERFLOW_ERR)
            return std::make_tuple(is_negative ? std::numeric_limits<T>::min() : std::numeric_limits<T>::max(), err);
        // todo handle truncate error

        if (is_negative)
        {
            if (uint_value > std::numeric_limits<std::make_unsigned_t<T>>::max() / 2 + 1)
                return std::make_tuple(std::numeric_limits<T>::min(), OVERFLOW_ERR);
            return std::make_tuple(static_cast<T>(-uint_value), NONE);
        }
        else
        {
            if (uint_value > std::numeric_limits<T>::max())
                return std::make_tuple(std::numeric_limits<T>::max(), OVERFLOW_ERR);
            return std::make_tuple(static_cast<T>(uint_value), NONE);
        }
    }

    static ToFieldType realToInt(Float64 value, bool in_union, DAGContext & dag)
    {
        // types.RoundFloat uses ties-to-even. Decimal inputs use ModeHalfUp instead.
        const auto rounded = std::nearbyint(value);
        constexpr auto upper = std::numeric_limits<ToFieldType>::max();
        constexpr auto lower = std::numeric_limits<ToFieldType>::min();
        if constexpr (to_unsigned)
        {
            if (in_union && value < 0)
                return 0;
            if (rounded < 0)
            {
                dag.handleOverflowError("cast real as unsigned");
                if (dag.shouldClipToZero())
                    return 0;
                return static_cast<UInt64>(
                    static_cast<Int64>(std::max(rounded, static_cast<Float64>(std::numeric_limits<Int64>::min()))));
            }
        }
        else
        {
            if (rounded < static_cast<Float64>(lower))
            {
                dag.handleOverflowError("cast real as int");
                return lower;
            }
            // TiDB accepts float64(MaxInt64), which rounds to 2^63.
            if (rounded == static_cast<Float64>(upper))
                return upper;
        }
        if (!(rounded < static_cast<Float64>(upper)))
        {
            dag.handleOverflowError("cast real as int");
            return upper;
        }
        return static_cast<ToFieldType>(rounded);
    }

    template <typename T>
    static ToFieldType decimalToInt(T v, ScaleType scale, bool in_union, DAGContext & dag)
    {
        if (scale)
        {
            const auto divisor = getScaleMultiplier<T>(scale);
            const auto remainder = v % divisor;
            v /= divisor;
            if (remainder >= divisor / 2)
                ++v;
            else if (remainder <= -(divisor / 2))
                --v;
        }
        if constexpr (to_unsigned)
        {
            if (v < 0)
            {
                if (!in_union)
                    dag.handleOverflowError("cast decimal as unsigned");
                return 0;
            }
        }
        else if (v < std::numeric_limits<Int64>::min())
        {
            dag.handleOverflowError("cast decimal as int");
            return std::numeric_limits<Int64>::min();
        }
        if (v > static_cast<Int128>(std::numeric_limits<ToFieldType>::max()))
        {
            dag.handleOverflowError("cast decimal as int");
            return std::numeric_limits<ToFieldType>::max();
        }
        return static_cast<ToFieldType>(v);
    }

    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        bool in_union,
        const tipb::FieldType &,
        const Context & context)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();

        auto col_to = ColumnVector<ToFieldType>::create(size, 0);
        typename ColumnVector<ToFieldType>::Container & vec_to = col_to->getData();

        if constexpr (IsDecimal<FromFieldType>)
        {
            /// cast decimal as int
            const auto * col_from = checkAndGetColumn<ColumnDecimal<FromFieldType>>(input.column.get());

            auto & dag = *context.getDAGContext();
            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                vec_to[i] = decimalToInt(col_from->getData()[i].value, col_from->getScale(), in_union, dag);
            }
        }
        else if constexpr (
            std::is_same_v<FromDataType, DataTypeMyDateTime> || std::is_same_v<FromDataType, DataTypeMyDate>)
        {
            /// cast time as int
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                if constexpr (std::is_same_v<DataTypeMyDate, FromDataType>)
                {
                    MyDate date(vec_from[i]);
                    vec_to[i] = date.year * 10000 + date.month * 100 + date.day;
                }
                else
                {
                    MyDateTime date_time(vec_from[i]);
                    vec_to[i] = date_time.year * 10000000000ULL + date_time.month * 100000000ULL
                        + date_time.day * 1000000 + date_time.hour * 10000 + date_time.minute * 100 + date_time.second;
                }
            }
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            /// cast string as int
            const auto * col_from_string = checkAndGetColumn<ColumnString>(input.column.get());
            auto & dag = *context.getDAGContext();
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                vec_to[i] = static_cast<ToFieldType>(
                    TiDBCast::parseInteger(col_from_string->getDataAt(i), to_unsigned, in_union, dag));
            }
        }
        else if constexpr (std::is_integral_v<FromFieldType>)
        {
            /// cast enum/int as int
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            for (size_t i = 0; i < size; i++)
            {
                if constexpr (to_unsigned && std::is_signed_v<FromFieldType>)
                {
                    if (in_union && vec_from[i] < 0)
                        continue;
                }
                vec_to[i] = static_cast<ToFieldType>(vec_from[i]);
            }
        }
        else if constexpr (std::is_floating_point_v<FromFieldType>)
        {
            /// cast real as int
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            auto & dag = *context.getDAGContext();
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                vec_to[i] = realToInt(vec_from[i], in_union, dag);
            }
        }
        else
        {
            throw Exception(
                "Illegal column " + input.column->getName() + " of first argument of function tidb_cast",
                ErrorCodes::ILLEGAL_COLUMN);
        }

        input.setResult(block.getByPosition(result), std::move(col_to));
    }
};

/// cast int/real/decimal/time/string as real
template <typename FromDataType, typename ToDataType, bool check_input_null, bool to_unsigned>
struct TiDBConvertToFloat
{
    static_assert(std::is_same_v<ToDataType, DataTypeFloat32> || std::is_same_v<ToDataType, DataTypeFloat64>);
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;

    static Float64 produceTargetFloat64(
        Float64 value,
        bool need_truncate,
        Float64 shift,
        Float64 max_f,
        const Context & context)
    {
        if (need_truncate)
        {
            value *= shift;
            value = std::nearbyint(value) / shift;
            if (value > max_f)
            {
                context.getDAGContext()->handleOverflowError("cast as real");
                value = max_f;
            }
            if (value < -max_f)
            {
                context.getDAGContext()->handleOverflowError("cast as real");
                value = -max_f;
            }
        }
        if constexpr (to_unsigned)
        {
            if (value < 0)
            {
                context.getDAGContext()->handleOverflowError("cast as real");
                value = 0;
            }
        }
        return value;
    }

    template <typename T>
    static std::enable_if_t<std::is_floating_point_v<T> || std::is_integral_v<T>, Float64> toFloat(
        const T & value,
        bool need_truncate,
        Float64 shift,
        Float64 max_f,
        const Context & context)
    {
        auto float_value = static_cast<Float64>(value);
        return produceTargetFloat64(float_value, need_truncate, shift, max_f, context);
    }

    template <typename T>
    static std::enable_if_t<std::is_floating_point_v<T> || std::is_integral_v<T>, Float64> toFloat(const T & value)
    {
        return static_cast<Float64>(value);
    }

    template <typename T>
    static Float64 toFloat(const DecimalField<T> & value)
    {
        return static_cast<Float64>(value);
    }

    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        bool in_union,
        const tipb::FieldType & tp,
        const Context & context)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();

        /// NOTICE: Since ToFieldType only can be Float32 or Float64, convert from_value to Float64 and then implicitly cast to ToFieldType is fine.
        auto col_to = ColumnVector<ToFieldType>::create(size, 0);
        typename ColumnVector<ToFieldType>::Container & vec_to = col_to->getData();

        if constexpr (IsDecimal<FromFieldType>)
        {
            /// cast decimal as real
            const auto * col_from = checkAndGetColumn<ColumnDecimal<FromFieldType>>(input.column.get());

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                auto raw_field = (*col_from)[i];
                const auto & field = raw_field.template safeGet<DecimalField<FromFieldType>>();
                vec_to[i] = to_unsigned && in_union && field.getValue().value < 0 ? 0 : toFloat(field);
            }
        }
        else if constexpr (
            std::is_same_v<FromDataType, DataTypeMyDateTime> || std::is_same_v<FromDataType, DataTypeMyDate>)
        {
            /// cast time as real
            const auto & type = static_cast<const FromDataType &>(*input.type);

            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                if constexpr (std::is_same_v<DataTypeMyDate, FromDataType>)
                {
                    MyDate date(vec_from[i]);
                    vec_to[i] = toFloat(date.year * 10000 + date.month * 100 + date.day);
                }
                else
                {
                    MyDateTime date_time(vec_from[i]);
                    if (type.getFraction() > 0)
                        vec_to[i] = toFloat(
                            date_time.year * 10000000000ULL + date_time.month * 100000000ULL + date_time.day * 1000000
                            + date_time.hour * 10000 + date_time.minute * 100 + date_time.second
                            + date_time.micro_second / 1000000.0);
                    else
                        vec_to[i] = toFloat(
                            date_time.year * 10000000000ULL + date_time.month * 100000000ULL + date_time.day * 1000000
                            + date_time.hour * 10000 + date_time.minute * 100 + date_time.second);
                }
            }
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            /// cast string as real
            const auto * col_from_string = checkAndGetColumn<ColumnString>(input.column.get());
            auto & dag = *context.getDAGContext();
            bool need_truncate = tp.has_flen() && tp.has_decimal() && tp.flen() != -1 && tp.decimal() != -1
                && tp.flen() >= tp.decimal();
            Float64 shift = 0;
            Float64 max_f = 0;
            if (need_truncate)
            {
                shift = std::pow(static_cast<Float64>(10), tp.decimal());
                max_f = std::pow(static_cast<Float64>(10), tp.flen() - tp.decimal()) - 1.0 / shift;
            }
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                const auto parsed = TiDBCast::parseReal(*col_from_string, i, dag);
                vec_to[i] = produceTargetFloat64(
                    to_unsigned && in_union && parsed < 0 ? 0 : parsed,
                    need_truncate,
                    shift,
                    max_f,
                    context);
            }
        }
        else if constexpr (std::is_integral_v<FromFieldType> || std::is_floating_point_v<FromFieldType>)
        {
            /// cast enum/int/real as real
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();
            for (size_t i = 0; i < size; i++)
            {
                const auto value = vec_from[i];
                if constexpr (to_unsigned && std::is_signed_v<FromFieldType>)
                {
                    if (in_union && value < 0)
                        continue;
                    if constexpr (std::is_integral_v<FromFieldType>)
                    {
                        vec_to[i] = toFloat(static_cast<UInt64>(value));
                        continue;
                    }
                }
                vec_to[i] = toFloat(value);
            }
        }
        else
        {
            throw Exception(
                "Illegal column " + input.column->getName() + " for first argument of function tidb_cast",
                ErrorCodes::ILLEGAL_COLUMN);
        }

        input.setResult(block.getByPosition(result), std::move(col_to));
    }
};

/// cast int/real/decimal/enum/string/time/string as decimal
// todo TiKV does not check unsigned flag but TiDB checks, currently follow TiKV's code, maybe changed latter
// There are two optimizations in TiDBConvertToDecimal:
// 1. Skip overflow check if possible, such as cast(tiny_int_val as decimal(10, 0)),
//    we can skip check overflow, because max_tiny_int(127) < to_max_val(10^9).
// 2. Use appropriate type for multiplication of from_int_val and scale_mul(which is 10^abs(scale_diff)).
//    The original implementation always uses Int256, which is very slow.
// The general idea is:
// 1. If from_type_prec + scale_diff <= to_type_prec, we can skip overflow check.
//    Because the max value of from type is less than the max value of to type, so no overflow will happen.
// 2. CastInternalType is the int type with minimum prec which satisfies: from_type_prec + scale_diff <= IntPrec<CastInternalType>::prec - 1.
//    So on the one hand CastInternalType can hold both from_int_value and the result of multiplication of from_int_val and scale_mul,
//    on the other hand the multiplication is as fast as possible.
// NOTE: scale_diff = to_type_scale - from_type_scale.
// NOTE: The above two optimizations only take effects when from type is int/decimal/date/dateimte.
//       The logic of cast doesn't care about CastInternalType(Int512) and can_skip_check_overflow(false) at all when from_type is real or string.
template <
    typename FromDataType,
    typename ToFieldType,
    bool check_input_null,
    bool can_skip_check_overflow,
    typename CastInternalType>
struct TiDBConvertToDecimal
{
    using FromFieldType = typename FromDataType::FieldType;

    template <typename T, typename U>
    static U toTiDBDecimalInternal(
        T int_value,
        const CastInternalType & max_value,
        const CastInternalType & scale_mul,
        const Context & context)
    {
        // int_value is the value that exposes to user. Such as cast(val to decimal), val is the int_value which used by user.
        // And val * scale_mul is the scaled_value, which is stored in ColumnDecimal internally.
        static_assert(std::is_integral_v<T>);
        using UType = typename U::NativeType;

        CastInternalType scaled_value = static_cast<CastInternalType>(int_value) * scale_mul;
        return handleOverflowErrorForIntAndDecimal<UType>(context, scaled_value, max_value, "cast to decimal");
    }

    template <typename U>
    static U toTiDBDecimal(
        MyDateTime & date_time,
        const CastInternalType & max_value,
        ScaleType from_scale,
        ScaleType to_scale,
        const CastInternalType & scale_mul,
        int fsp,
        const Context & context)
    {
        UInt64 value_without_fsp = date_time.year * 10000000000ULL + date_time.month * 100000000ULL
            + date_time.day * 1000000ULL + date_time.hour * 10000ULL + date_time.minute * 100ULL + date_time.second;
        if (fsp > 0)
        {
            Int128 value = static_cast<Int128>(value_without_fsp) * 1000000 + date_time.micro_second;
            Decimal128 decimal(value);
            return toTiDBDecimal<Decimal128, U>(decimal, from_scale, max_value, to_scale, scale_mul, context);
        }
        else
        {
            return toTiDBDecimalInternal<UInt64, U>(value_without_fsp, max_value, scale_mul, context);
        }
    }

    template <typename U>
    static U toTiDBDecimal(
        MyDate & date,
        const CastInternalType & max_value,
        const CastInternalType & scale_mul,
        const Context & context)
    {
        UInt64 value = date.year * 10000 + date.month * 100 + date.day;
        return toTiDBDecimalInternal<UInt64, U>(value, max_value, scale_mul, context);
    }

    template <typename T, typename U>
    static std::enable_if_t<std::is_integral_v<T>, U> toTiDBDecimal(
        T value,
        const CastInternalType & max_value,
        const CastInternalType & scale_mul,
        const Context & context)
    {
        if constexpr (std::is_signed_v<T>)
            return toTiDBDecimalInternal<T, U>(value, max_value, scale_mul, context);
        else
            return toTiDBDecimalInternal<UInt64, U>(static_cast<UInt64>(value), max_value, scale_mul, context);
    }

    template <typename T, typename U>
    static std::enable_if_t<std::is_floating_point_v<T>, U> toTiDBDecimal(
        T value,
        PrecType prec,
        ScaleType scale,
        const Context & context)
    {
        using UType = typename U::NativeType;
        bool neg = false;
        if (value < 0)
        {
            neg = true;
            value = -value;
        }
        for (ScaleType i = 0; i < scale; i++)
        {
            value *= 10;
        }
        auto max_value = DecimalMaxValue::get(prec);
        if (value > static_cast<Float64>(max_value))
        {
            context.getDAGContext()->handleOverflowError("cast real to decimal");
            if (!neg)
                return static_cast<UType>(max_value);
            else
                return static_cast<UType>(-max_value);
        }
        // rounding
        T ten_times_value = value * 10;
        UType v(value);
        Int32 remain = static_cast<Int32>(Int256(ten_times_value) % 10);
        if (remain != 0)
            context.getDAGContext()->handleTruncateError("cast real as decimal");
        if (remain % 10 >= 5)
        {
            v++;
        }
        if (neg)
        {
            v = -v;
        }
        return v;
    }

    template <typename T, typename U>
    static std::enable_if_t<IsDecimal<T>, U> toTiDBDecimal(
        const T & v,
        ScaleType v_scale,
        const CastInternalType & max_value,
        ScaleType scale,
        const CastInternalType & scale_mul,
        const Context & context)
    {
        using UType = typename U::NativeType;
        auto value = static_cast<CastInternalType>(v.value);

        if (v_scale < scale)
        {
            value *= scale_mul;
        }
        else if (v_scale > scale)
        {
            const bool neg = (value < 0);
            const bool need_to_round = ((neg ? -value : value) % scale_mul) >= (scale_mul / 2);
            auto old_value = value;
            value /= scale_mul;
            if (need_to_round)
            {
                if (neg)
                    --value;
                else
                    ++value;
            }
            if (old_value != value * scale_mul)
                context.getDAGContext()->appendWarning("Truncate in cast decimal as decimal");
        }
        else
        {
            // If v_scale == scale, then scale_mul must be 1, no need to touch value.
            assert(scale_mul == 1);
        }

        return handleOverflowErrorForIntAndDecimal<UType>(context, value, max_value, "cast decimal to decimal");
    }

    struct DecimalParts
    {
        StringRef int_part;
        StringRef frac_part;
        StringRef exp_part;
    };

    static DecimalParts splitDecimalString(const StringRef & value)
    {
        DecimalParts ret;
        ret.int_part.size = ret.frac_part.size = ret.exp_part.size = 0;
        size_t start = 0;
        size_t end = 0;
        if (value.data[end] == '+' || value.data[end] == '-')
            end++;
        for (; end < value.size; end++)
        {
            if (value.data[end] > '9' || value.data[end] < '0')
                break;
        }
        ret.int_part.data = &value.data[start];
        ret.int_part.size = end - start;
        if (end < value.size && value.data[end] == '.')
        {
            /// frac part
            start = end + 1;
            end = start;
            for (; end < value.size; end++)
            {
                if (value.data[end] > '9' || value.data[end] < '0')
                    break;
            }
            ret.frac_part.data = &value.data[start];
            ret.frac_part.size = end - start;
        }
        if (end < value.size && (value.data[end] == 'e' || value.data[end] == 'E'))
        {
            /// exponent part
            start = end + 1;
            end = start;
            if (value.data[end] == '+' || value.data[end] == '-')
                end++;
            for (; end < value.size; end++)
            {
                if (value.data[end] > '9' || value.data[end] < '0')
                    break;
            }
            ret.exp_part.data = &value.data[start];
            ret.exp_part.size = end - start;
        }
        return ret;
    }

    template <typename U>
    static U strToTiDBDecimal(const StringRef & value, PrecType prec, ScaleType scale, const Context & context)
    {
        using UType = typename U::NativeType;
        const StringRef trim_string = trim(value);
        if (trim_string.size == 0)
            return static_cast<UType>(0);
        DecimalParts decimal_parts = splitDecimalString(value);
        Int64 frac_offset_by_exponent = 0;
        CastError err = NONE;
        if (decimal_parts.exp_part.size != 0)
        {
            std::tie(frac_offset_by_exponent, err)
                = TiDBConvertToInteger<DataTypeUInt8, DataTypeInt64, false>::toInt<Int64>(decimal_parts.exp_part);
            /// follow TiDB's code
            if (err == OVERFLOW_ERR || frac_offset_by_exponent > std::numeric_limits<Int32>::max() / 2
                || frac_offset_by_exponent < std::numeric_limits<Int32>::min() / 2)
            {
                context.getDAGContext()->handleOverflowError("cast string as decimal");
                if (decimal_parts.exp_part.data[0] == '-')
                    return static_cast<UType>(0);
                else
                    return static_cast<UType>(DecimalMaxValue::get(prec));
            }
        }
        Int256 v = 0;
        bool is_negative = false;
        size_t pos = 0;
        if (decimal_parts.int_part.data[pos] == '+' || decimal_parts.int_part.data[pos] == '-')
        {
            if (decimal_parts.int_part.data[pos] == '-')
                is_negative = true;
            pos++;
        }
        Int256 max_value = DecimalMaxValue::get(prec);

        Int64 current_scale = frac_offset_by_exponent >= 0
            ? -(decimal_parts.int_part.size - pos + frac_offset_by_exponent)
            : -frac_offset_by_exponent - (decimal_parts.int_part.size - pos + decimal_parts.frac_part.size);

        /// handle original int part
        for (; pos < decimal_parts.int_part.size; pos++)
        {
            if (current_scale == scale)
                break;
            v = v * 10 + decimal_parts.int_part.data[pos] - '0';
            if (v > max_value)
            {
                context.getDAGContext()->handleOverflowError("cast string as decimal");
                return static_cast<UType>(is_negative ? -max_value : max_value);
            }
            current_scale++;
        }

        if (current_scale == scale)
        {
            if (pos < decimal_parts.int_part.size || decimal_parts.frac_part.size > 0)
                context.getDAGContext()->handleTruncateError("cast string as decimal");
            /// do not need to handle original frac part, just do rounding
            if (pos < decimal_parts.int_part.size)
            {
                if (decimal_parts.int_part.data[pos] >= '5')
                    v++;
            }
            else if (decimal_parts.frac_part.size > 0 && decimal_parts.frac_part.data[0] >= '5')
            {
                v++;
            }
        }
        else
        {
            /// handle original frac part
            pos = 0;
            for (; pos < decimal_parts.frac_part.size; pos++)
            {
                if (current_scale == scale)
                    break;
                v = v * 10 + decimal_parts.frac_part.data[pos] - '0';
                if (v > max_value)
                {
                    context.getDAGContext()->handleOverflowError("cast string as decimal");
                    return static_cast<UType>(is_negative ? -max_value : max_value);
                }
                current_scale++;
            }
            if (current_scale == scale)
            {
                if (pos < decimal_parts.frac_part.size)
                    context.getDAGContext()->handleTruncateError("cast string as decimal");
                if (pos < decimal_parts.frac_part.size && decimal_parts.frac_part.data[pos] >= '5')
                    v++;
            }
            else
            {
                while (current_scale < scale)
                {
                    v *= 10;
                    if (v > max_value)
                    {
                        context.getDAGContext()->handleOverflowError("cast string as decimal");
                        return static_cast<UType>(is_negative ? -max_value : max_value);
                    }
                    current_scale++;
                }
            }
        }

        if (v > max_value)
        {
            context.getDAGContext()->handleOverflowError("cast string as decimal");
            return static_cast<UType>(is_negative ? -max_value : max_value);
        }
        return static_cast<UType>(is_negative ? -v : v);
    }

    /// cast int/real/enum/string/time/decimal as decimal
    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        PrecType prec [[maybe_unused]],
        ScaleType scale,
        bool,
        const tipb::FieldType &,
        const Context & context)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();
        auto col_to = ColumnDecimal<ToFieldType>::create(size, static_cast<ToFieldType>(0), scale);
        typename ColumnDecimal<ToFieldType>::Container & vec_to = col_to->getData();

        if constexpr (IsDecimal<FromFieldType>)
        {
            /// cast decimal as decimal
            const auto * col_from = checkAndGetColumn<ColumnDecimal<FromFieldType>>(input.column.get());
            const typename ColumnDecimal<FromFieldType>::Container & vec_from = col_from->getData();

            const CastInternalType max_value = getMaxValueIfNecessary(prec);
            const CastInternalType scale_mul = getScaleMulForDecimalToDecimal(col_from->getScale(), scale);
            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                vec_to[i] = toTiDBDecimal<FromFieldType, ToFieldType>(
                    vec_from[i],
                    vec_from.getScale(),
                    max_value,
                    scale,
                    scale_mul,
                    context);
            }
        }
        else if constexpr (
            std::is_same_v<DataTypeMyDateTime, FromDataType> || std::is_same_v<DataTypeMyDate, FromDataType>)
        {
            /// cast time as decimal
            const auto & type = static_cast<const FromDataType &>(*input.type);

            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();

            const CastInternalType max_value = getMaxValueIfNecessary(prec);
            if constexpr (std::is_same_v<DataTypeMyDate, FromDataType>)
            {
                const CastInternalType scale_mul = getScaleMultiplier<CastInternalType>(scale);
                for (size_t i = 0; i < size; ++i)
                {
                    if (input.isNullAt(i))
                        continue;
                    MyDate date(vec_from[i]);
                    vec_to[i] = toTiDBDecimal<ToFieldType>(date, max_value, scale_mul, context);
                }
            }
            else
            {
                // Check getMinPrecForHoldingDatetime() to see why from_scale is 6.
                static constexpr ScaleType from_scale = 6;
                const CastInternalType scale_mul = getScaleMulForDecimalToDecimal(from_scale, scale);
                for (size_t i = 0; i < size; ++i)
                {
                    if (input.isNullAt(i))
                        continue;
                    MyDateTime date_time(vec_from[i]);
                    vec_to[i] = toTiDBDecimal<ToFieldType>(
                        date_time,
                        max_value,
                        from_scale,
                        scale,
                        scale_mul,
                        type.getFraction(),
                        context);
                }
            }
        }
        else if constexpr (std::is_same_v<DataTypeString, FromDataType>)
        {
            /// cast string as decimal
            const auto * col_from_string = checkAndGetColumn<ColumnString>(input.column.get());
            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                vec_to[i] = strToTiDBDecimal<ToFieldType>(col_from_string->getDataAt(i), prec, scale, context);
            }
        }
        else if (
            const ColumnVector<FromFieldType> * col_from
            = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get()))
        {
            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();

            if constexpr (std::is_integral_v<FromFieldType>)
            {
                /// cast enum/int as decimal
                const CastInternalType max_value = getMaxValueIfNecessary(prec);
                const CastInternalType scale_mul = getScaleMultiplier<CastInternalType>(scale);
                for (size_t i = 0; i < size; ++i)
                {
                    if (input.isNullAt(i))
                        continue;
                    vec_to[i] = toTiDBDecimal<FromFieldType, ToFieldType>(vec_from[i], max_value, scale_mul, context);
                }
            }
            else
            {
                static_assert(std::is_floating_point_v<FromFieldType>);
                /// cast real as decimal
                for (size_t i = 0; i < size; ++i)
                {
                    if (input.isNullAt(i))
                        continue;
                    // Always use Float64 to avoid overflow for vec_from[i] * 10^scale.
                    vec_to[i]
                        = toTiDBDecimal<Float64, ToFieldType>(static_cast<Float64>(vec_from[i]), prec, scale, context);
                }
            }
        }
        else
        {
            throw Exception(
                "Illegal column " + input.column->getName() + " of first argument of function tidb_cast",
                ErrorCodes::ILLEGAL_COLUMN);
        }
        input.setResult(block.getByPosition(result), std::move(col_to));
    }

    template <typename ReturnType>
    static ReturnType handleOverflowErrorForIntAndDecimal(
        const Context & context,
        const CastInternalType & to_value,
        const CastInternalType & max_value [[maybe_unused]],
        const String & msg)
    {
        if constexpr (!can_skip_check_overflow)
        {
            if (to_value > max_value || to_value < -max_value)
            {
                context.getDAGContext()->handleOverflowError(msg);
                if (to_value > 0)
                    return static_cast<ReturnType>(max_value);
                else
                    return static_cast<ReturnType>(-max_value);
            }
        }
        return static_cast<ReturnType>(to_value);
    }

    // max_value is useless if can_skip_check_overflow is true.
    static CastInternalType getMaxValueIfNecessary(PrecType prec [[maybe_unused]])
    {
        if constexpr (!can_skip_check_overflow)
        {
            return static_cast<CastInternalType>(DecimalMaxValue::get(prec));
        }
        else
        {
            return 0;
        }
    }

    // Only used for cast decimal to decimal.
    static CastInternalType getScaleMulForDecimalToDecimal(ScaleType from_scale, ScaleType to_scale)
    {
        const ScaleType scale_diff = ((from_scale > to_scale) ? (from_scale - to_scale) : (to_scale - from_scale));
        return getScaleMultiplier<CastInternalType>(scale_diff);
    }
};

/// cast int/real/decimal/time/string as Date/DateTime
template <typename FromDataType, typename ToDataType, bool check_input_null>
struct TiDBConvertToTime
{
public:
    static_assert(std::is_same_v<ToDataType, DataTypeMyDate> || std::is_same_v<ToDataType, DataTypeMyDateTime>);

    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;

    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        bool,
        const tipb::FieldType &,
        const Context &)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();
        auto col_to = ColumnUInt64::create(size, 0);
        ColumnUInt64::Container & vec_to = col_to->getData();

        const auto & type = static_cast<const FromDataType &>(*input.type);

        int to_fsp [[maybe_unused]] = 0;
        if constexpr (std::is_same_v<ToDataType, DataTypeMyDateTime>)
        {
            const auto * tp
                = dynamic_cast<const DataTypeMyDateTime *>(removeNullable(block.getByPosition(result).type).get());
            to_fsp = tp->getFraction();
        }

        // Invalid dates can produce new NULLs even when the input is not nullable.
        ColumnUInt8::MutablePtr col_null_map_to;
        if constexpr (check_input_null)
            col_null_map_to = ColumnUInt8::create(input.nullable->getNullMapColumn());
        else if (block.getByPosition(result).type->isNullable())
            col_null_map_to = ColumnUInt8::create(size, 0);

        const auto set_null = [&](size_t i) {
            if (!col_null_map_to)
                TiDBCast::throwNullToNonNullable();
            col_null_map_to->getData()[i] = 1;
        };
        if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            // cast string as time
            const auto * col_from = checkAndGetColumn<ColumnString>(input.column.get());
            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                String string_value = col_from->getDataAt(i).toString();

                Field packed_uint_value = parseMyDateTime(string_value, to_fsp, checkTimeValidAllowMonthAndDayZero);

                if (packed_uint_value.isNull())
                {
                    set_null(i);
                    continue;
                }

                UInt64 packed_uint = packed_uint_value.template safeGet<UInt64>();
                MyDateTime datetime(packed_uint);
                if constexpr (std::is_same_v<ToDataType, DataTypeMyDate>)
                {
                    MyDate date(datetime.year, datetime.month, datetime.day);
                    vec_to[i] = date.toPackedUInt();
                }
                else
                {
                    vec_to[i] = packed_uint;
                }
            }
        }
        else if constexpr (
            std::is_same_v<FromDataType, DataTypeMyDate> || std::is_same_v<FromDataType, DataTypeMyDateTime>)
        {
            // cast time as time
            const auto * col_from = checkAndGetColumn<ColumnUInt64>(input.column.get());
            const ColumnUInt64::Container & vec_from = col_from->getData();

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                MyDateTime datetime(vec_from[i]);

                if constexpr (std::is_same_v<ToDataType, DataTypeMyDate>)
                {
                    MyDate date(datetime.year, datetime.month, datetime.day);
                    vec_to[i] = date.toPackedUInt();
                }
                else
                {
                    int from_fsp = 0;
                    if constexpr (std::is_same_v<FromDataType, DataTypeMyDateTime>)
                    {
                        const auto & from_type = static_cast<const DataTypeMyDateTime &>(type);
                        from_fsp = from_type.getFraction();
                    }
                    UInt32 micro_second = datetime.micro_second;
                    UInt64 packed_uint = vec_from[i];
                    if (to_fsp < from_fsp)
                    {
                        micro_second = micro_second / std::pow(10, 6 - to_fsp - 1);
                        micro_second = (micro_second + 5) / 10;
                        // Overflow
                        if (micro_second >= std::pow(10, to_fsp))
                        {
                            static const auto & lut = DateLUT::instance("UTC");
                            datetime.micro_second = 0;
                            packed_uint = datetime.toPackedUInt();
                            packed_uint = AddSecondsImpl::execute(packed_uint, 1, lut);
                        }
                        else
                        {
                            datetime.micro_second = micro_second * std::pow(10, 6 - to_fsp);
                            packed_uint = datetime.toPackedUInt();
                        }
                    }
                    vec_to[i] = packed_uint;
                }
            }
        }
        else if constexpr (std::is_integral_v<FromFieldType>)
        {
            // cast int as time
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());

            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                MyDateTime datetime(0, 0, 0, 0, 0, 0, 0);
                bool is_null = numberToDateTime(vec_from[i], datetime, false);

                if (is_null)
                {
                    set_null(i);
                    continue;
                }

                if constexpr (std::is_same_v<ToDataType, DataTypeMyDate>)
                {
                    MyDate date(datetime.year, datetime.month, datetime.day);
                    vec_to[i] = date.toPackedUInt();
                }
                else
                {
                    vec_to[i] = datetime.toPackedUInt();
                }
            }
        }
        else if constexpr (std::is_floating_point_v<FromFieldType>)
        {
            // cast float as time
            // MySQL compatibility: 0 should not be converted to null, see TiDB#11203
            const ColumnVector<FromFieldType> * col_from
                = checkAndGetColumn<ColumnVector<FromFieldType>>(input.column.get());

            const typename ColumnVector<FromFieldType>::Container & vec_from = col_from->getData();

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                Float64 value = vec_from[i];
                // Convert to string and then parse to time
                String value_str = toString(value);

                Field packed_uint_value = parseMyDateTimeFromFloat(value_str, to_fsp, noNeedCheckTime);

                if (packed_uint_value.isNull())
                {
                    set_null(i);
                    continue;
                }

                UInt64 packed_uint = packed_uint_value.template safeGet<UInt64>();
                MyDateTime datetime(packed_uint);
                if constexpr (std::is_same_v<ToDataType, DataTypeMyDate>)
                {
                    MyDate date(datetime.year, datetime.month, datetime.day);
                    vec_to[i] = date.toPackedUInt();
                }
                else
                {
                    vec_to[i] = packed_uint;
                }
            }
        }
        else if constexpr (IsDecimal<FromFieldType>)
        {
            const auto * col_from = checkAndGetColumn<ColumnDecimal<FromFieldType>>(input.column.get());
            const typename ColumnDecimal<FromFieldType>::Container & vec_from = col_from->getData();

            for (size_t i = 0; i < size; i++)
            {
                if (input.isNullAt(i))
                    continue;
                String value_str = vec_from[i].toString(type.getScale());

                Field value = parseMyDateTimeFromFloat(value_str, to_fsp, noNeedCheckTime);

                if (value.getType() == Field::Types::Null)
                {
                    set_null(i);
                    continue;
                }

                MyDateTime datetime(value.template safeGet<UInt64>());
                if constexpr (std::is_same_v<ToDataType, DataTypeMyDate>)
                {
                    MyDate date(datetime.year, datetime.month, datetime.day);
                    vec_to[i] = date.toPackedUInt();
                }
                else
                {
                    vec_to[i] = datetime.toPackedUInt();
                }
            }
        }
        else
        {
            throw Exception(
                fmt::format("Illegal column {} of first argument of function tidb_cast", input.column->getName()),
                ErrorCodes::ILLEGAL_COLUMN);
        }

        if (col_null_map_to)
            block.getByPosition(result).column = ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
        else
            block.getByPosition(result).column = std::move(col_to);
    }

private:
    template <typename T>
    static void handleInvalidTime(const Context & context, const T & value)
    {
        context.getDAGContext()->handleInvalidTime(
            fmt::format("Invalid time value: '{}'", value),
            Errors::Types::WrongValue);
    }
};

/// cast time/duration as duration
/// TODO: support more types convert to duration
template <typename FromDataType, typename ToDataType, bool check_input_null>
struct TiDBConvertToDuration
{
    static_assert(std::is_same_v<ToDataType, DataTypeMyDuration>);

    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;

    static void execute(
        Block & block,
        const ColumnNumbers & arguments,
        [[maybe_unused]] size_t result,
        bool,
        const tipb::FieldType &,
        [[maybe_unused]] const Context & context)
    {
        const TiDBCast::Input<check_input_null> input(block.getByPosition(arguments[0]));
        const size_t size = input.column->size();
        ColumnPtr values;

        if constexpr (std::is_same_v<FromDataType, DataTypeMyDuration>)
        {
            const auto & from_type = checkAndGetDataType<DataTypeMyDuration>(input.type.get());
            int from_fsp = from_type->getFsp();
            const auto & to_type
                = checkAndGetDataType<DataTypeMyDuration>(removeNullable(block.getByPosition(result).type).get());
            int to_fsp = to_type->getFsp();
            if (to_fsp > from_fsp)
                values = input.column;
            else
            {
                // round half up
                const auto & from_col
                    = checkAndGetColumn<ColumnVector<DataTypeMyDuration::FieldType>>(input.column.get());
                const auto & from_vec = from_col->getData();
                auto to_col = ColumnVector<Int64>::create();
                auto & to_vec = to_col->getData();
                to_vec.resize_fill_zero(size);

                for (size_t i = 0; i < size; ++i)
                {
                    if (input.isNullAt(i))
                        continue;
                    to_vec[i] = round(from_vec[i], (6 - to_fsp) + 3);
                }
                values = std::move(to_col);
            }
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeMyDate>)
        {
            // cast date as duration
            const auto & to_type
                = checkAndGetDataType<DataTypeMyDuration>(removeNullable(block.getByPosition(result).type).get());
            values = to_type->createColumnConst(
                size,
                toField(
                    0)); // The DATE type is used for values with a date part but no time part. The value of Duration is always zero.
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeMyDateTime>)
        {
            // cast time as duration
            const auto * col_from = checkAndGetColumn<ColumnUInt64>(input.column.get());
            const ColumnUInt64::Container & from_vec = col_from->getData();
            const auto & from_type = checkAndGetDataType<DataTypeMyDateTime>(input.type.get());
            int from_fsp = from_type->getFraction();

            auto to_col = ColumnVector<Int64>::create();
            auto & vec_to = to_col->getData();
            vec_to.resize_fill_zero(size);
            const auto & to_type
                = checkAndGetDataType<DataTypeMyDuration>(removeNullable(block.getByPosition(result).type).get());
            int to_fsp = to_type->getFsp();

            for (size_t i = 0; i < size; ++i)
            {
                if (input.isNullAt(i))
                    continue;
                MyDateTime datetime(from_vec[i]);
                MyDuration duration(
                    1 /*neg*/,
                    datetime.hour,
                    datetime.minute,
                    datetime.second,
                    datetime.micro_second,
                    from_fsp);
                if (to_fsp < from_fsp)
                {
                    vec_to[i] = round(duration.nanoSecond(), (6 - to_fsp) + 3);
                }
                else
                {
                    vec_to[i] = duration.nanoSecond();
                }
            }
            values = std::move(to_col);
        }
        else
        {
            throw Exception(
                fmt::format("Illegal column {} of first argument of function tidb_cast", input.column->getName()),
                ErrorCodes::ILLEGAL_COLUMN);
        }

        input.setResult(block.getByPosition(result), std::move(values));
    }

    static Int64 round(Int64 x, int fsp)
    {
        Int64 scale = pow10[fsp];
        bool negative = x < 0;
        if (negative)
            x = -x;
        x = (x + scale / 2) / scale * scale;
        if (negative)
            x = -x;
        return x;
    }
};

template <typename...>
class ExecutableFunctionTiDBCast : public IExecutableFunction
{
public:
    using WrapperType
        = std::function<void(Block &, const ColumnNumbers &, size_t, bool, const tipb::FieldType &, const Context &)>;

    ExecutableFunctionTiDBCast(
        WrapperType && wrapper_function,
        const char * name_,
        bool in_union_,
        const tipb::FieldType & tidb_tp_,
        const Context & context_)
        : wrapper_function(std::move(wrapper_function))
        , name(name_)
        , in_union(in_union_)
        , tidb_tp(tidb_tp_)
        , context(context_)
    {}

    String getName() const override { return name; }

protected:
    void executeImpl(Block & block, const ColumnNumbers & arguments, size_t result) const override
    {
        ColumnNumbers new_arguments{arguments.front()};
        wrapper_function(block, new_arguments, result, in_union, tidb_tp, context);
    }

    bool useDefaultImplementationForConstants() const override { return true; }
    bool useDefaultImplementationForNulls() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

private:
    WrapperType wrapper_function;
    const char * name;
    bool in_union;
    tipb::FieldType tidb_tp;
    const Context & context;
};

using MonotonicityForRange
    = std::function<IFunctionBase::Monotonicity(const IDataType &, const Field &, const Field &)>;

/// FunctionTiDBCast implements SQL cast function in TiDB
/// The basic idea is to dispatch according to combinations of <From, To> parameter types
template <typename...>
class FunctionTiDBCast final : public IFunctionBase
{
public:
    bool isSuitableForShortCircuitArgumentsExecution() const override { return true; }

    bool canThrow() const override
    {
        // A non-nullable target rejects both input NULLs and NULLs from a failed date conversion.
        if (!return_type->isNullable()
            && (argument_types[0]->isNullable()
                || (return_type->isMyDateOrMyDateTime() && !argument_types[0]->isMyDateOrMyDateTime())))
            return true;

        const auto from = removeNullable(argument_types[0]);
        const auto to = removeNullable(return_type);
        if (isIdentityCast(from, to))
            return false;
        // Integer inputs only need a static_cast or clipping to zero for unsigned UNIONs.
        if (from->isInteger() && (checkDataType<DataTypeInt64>(to.get()) || checkDataType<DataTypeUInt64>(to.get())))
            return false;

        const auto * dag = context.getDAGContext();
        return !dag || dag->canThrowOnTruncate();
    }

    using WrapperType
        = std::function<void(Block &, const ColumnNumbers &, size_t, bool, const tipb::FieldType &, const Context &)>;

    FunctionTiDBCast(
        const Context & context,
        const char * name,
        MonotonicityForRange && monotonicity_for_range,
        const DataTypes & argument_types,
        const DataTypePtr & return_type,
        bool in_union_,
        const tipb::FieldType & tidb_tp_)
        : context(context)
        , name(name)
        , monotonicity_for_range(monotonicity_for_range)
        , argument_types(argument_types)
        , return_type(return_type)
        , in_union(in_union_)
        , tidb_tp(tidb_tp_)
    {}

    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getReturnType() const override { return return_type; }

    ExecutableFunctionPtr prepare(const Block & /*sample_block*/) const override
    {
        return std::make_shared<ExecutableFunctionTiDBCast<>>(
            prepare(getArgumentTypes()[0], getReturnType()),
            name,
            in_union,
            tidb_tp,
            context);
    }

    String getName() const override { return name; }

    bool hasInformationAboutMonotonicity() const override
    {
        //return static_cast<bool>(monotonicity_for_range);
        return false;
    }

    Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return monotonicity_for_range(type, left, right);
    }

    // rule: from_scale_prec <= to_decimal_prec
    template <typename FromDataType>
    static bool canSkipCheckOverflowForDecimal(
        DataTypePtr from_type,
        PrecType to_decimal_prec,
        ScaleType to_decimal_scale)
    {
        constexpr bool avoid_truncate_from_value = false;
        const PrecType from_scaled_prec
            = getMinPrecForHoldingFromValue<FromDataType>(from_type, to_decimal_scale, avoid_truncate_from_value);
        return from_scaled_prec <= to_decimal_prec;
    }

private:
    const Context & context;
    const char * name;
    MonotonicityForRange monotonicity_for_range;

    DataTypes argument_types;
    DataTypePtr return_type;

    bool in_union;
    tipb::FieldType tidb_tp;

    template <typename FromDataType>
    static bool getMinPrecForHoldingInteger(
        DataTypePtr from_type,
        ScaleType to_decimal_scale,
        PrecType & from_scaled_prec)
    {
        const auto f = [&from_scaled_prec, to_decimal_scale](const auto &, bool) -> bool {
            using FromFieldType = typename FromDataType::FieldType;
            // This is required because other types(like Float32) don't have template specialization for IntPrec.
            if constexpr (std::is_integral_v<FromFieldType>)
            {
                from_scaled_prec = IntPrec<FromFieldType>::prec + to_decimal_scale;
            }
            else
            {
                // Cannot reach here. castTypeToEither will return false directly.
                __builtin_unreachable();
                (void)from_scaled_prec;
                (void)to_decimal_scale;
            }
            return true;
        };

        return castTypeToEither<
            DataTypeUInt8,
            DataTypeUInt16,
            DataTypeUInt32,
            DataTypeUInt64,
            DataTypeInt8,
            DataTypeInt16,
            DataTypeInt32,
            DataTypeInt64,
            DataTypeEnum8,
            DataTypeEnum16>(from_type.get(), f);
    }

    static PrecType getMinPrecForHoldingDecimalInternal(
        PrecType from_prec,
        ScaleType from_scale,
        ScaleType to_scale,
        bool avoid_truncate_from_value)
    {
        Int64 scale_diff = static_cast<Int64>(to_scale) - static_cast<Int64>(from_scale);
        if (scale_diff < 0)
        {
            if (avoid_truncate_from_value)
                scale_diff = 0;
            else
                ++scale_diff;
        }
        return from_prec + scale_diff;
    }

    static bool getMinPrecForHoldingDatetime(
        DataTypePtr from_type,
        ScaleType to_decimal_scale,
        bool avoid_truncate_from_value,
        PrecType & from_scaled_prec)
    {
        if (const auto * datetime_type = checkAndGetDataType<DataTypeMyDateTime>(from_type.get()))
        {
            const auto fsp = datetime_type->getFraction();
            if (fsp > 0)
            {
                // Treat datetime(fsp) as decimal(20, 6).
                // Max value of datetime time is '9999-12-31 23:59:59.999999',
                // which will be treated as 99991231235959.999999 when doing cast,
                // so here we use 20 as its precision and 6 as its scale.
                from_scaled_prec
                    = getMinPrecForHoldingDecimalInternal(20, 6, to_decimal_scale, avoid_truncate_from_value);
            }
            else
            {
                // Max value of datetime time is '9999-12-31 23:59:59', which will be treated as 99991231235959.
                // So treat it as a int value whose precision is 14.
                assert(fsp == 0);
                from_scaled_prec = 14 + to_decimal_scale;
            }
            return true;
        }
        return false;
    }

    static bool getMinPrecForHoldingDecimal(
        DataTypePtr from_type,
        ScaleType to_decimal_scale,
        bool avoid_truncate_from_value,
        PrecType & from_scaled_prec)
    {
        return castTypeToEither<DataTypeDecimal32, DataTypeDecimal64, DataTypeDecimal128, DataTypeDecimal256>(
            from_type.get(),
            [to_decimal_scale, avoid_truncate_from_value, &from_scaled_prec](const auto & from_type_ptr, bool) {
                from_scaled_prec = getMinPrecForHoldingDecimalInternal(
                    from_type_ptr.getPrec(),
                    from_type_ptr.getScale(),
                    to_decimal_scale,
                    avoid_truncate_from_value);
                return true;
            });
    }

    // Cast optimization doesn't handle float/string/duration for now, so return a max prec value.
    static bool getMinPrecForHoldingOtherTypes(DataTypePtr from_type, PrecType & from_scaled_prec)
    {
        return castTypeToEither<DataTypeFloat32, DataTypeFloat64, DataTypeString, DataTypeMyDuration>(
            from_type.get(),
            [&from_scaled_prec](const auto &, bool) {
                from_scaled_prec = std::numeric_limits<PrecType>::max();
                return true;
            });
    }

    // The core function of the optimizations of TiDBConvertToDecimal. The basic idea has already described above.
    // avoid_truncate_from_value:
    //  1. True when determining CastInternalType to avoid truncating from_int_val when static_cast it to CastInternalType.
    //     Because it needs to hold both from_int_value and the result of multiplication(division when scale_diff is negative) of from_int_val and scale_mul.
    //     So if scale_diff is negative, we should reset scale_diff as zero to avoid from_int_value is truncated unexpectedly.
    //  2. False when determining if can_skip_overflow_check. Also the scale_diff should plus 1 if it's negative,
    //     Such as cast(99.9999 as decimal(4, 2)), after division, the internal int value of cast result is 10000 instead of 9999,
    //     because we need to round up during cast. In this case, overflow happens.
    //     So we plus 1 to scale_diff(check getMinPrecForHoldingDecimalInternal).
    //     Then the rule will be from_prec + scale_diff + 1 <= to_prec when scale_diff < 0.
    template <typename FromDataType>
    static PrecType getMinPrecForHoldingFromValue(
        DataTypePtr from_type,
        ScaleType to_decimal_scale,
        bool avoid_truncate_from_value)
    {
        PrecType from_scaled_prec = std::numeric_limits<PrecType>::max();

        if (getMinPrecForHoldingInteger<FromDataType>(from_type, to_decimal_scale, from_scaled_prec))
        {
            // cast(int/enum as decimal)
        }
        else if (checkDataType<DataTypeMyDate>(from_type.get()))
        {
            // cast(date as decimal)
            // The max value of date type is '9999-12-31', which will be treated as 99991231 when cast it as decimal,
            // so we use 8 as its precision.
            from_scaled_prec = 8 + to_decimal_scale;
        }
        else if (getMinPrecForHoldingDatetime(from_type, to_decimal_scale, avoid_truncate_from_value, from_scaled_prec))
        {
            // cast(datetime as decimal)
        }
        else if (getMinPrecForHoldingDecimal(from_type, to_decimal_scale, avoid_truncate_from_value, from_scaled_prec))
        {
            // cast(decimal as decimal)
        }
        else if (getMinPrecForHoldingOtherTypes(from_type, from_scaled_prec))
        {
            // cast(float/string as decimal); cast duration to decimal not pushed down for now.
        }
        else
        {
            __builtin_unreachable();
        }
        return from_scaled_prec;
    }

    // Determine CastInternalType template argument for TiDBConvertToDecimal,
    // which is used as the type in the multiplication/division of from_int_val and scale_mul.
    template <typename FromDataType, typename ToDataType, bool check_input_null>
    WrapperType createWrapperForDecimal(const DataTypePtr & from_type, const ToDataType * decimal_type) const
    {
        const bool avoid_truncate_from_value = true;
        PrecType from_scaled_prec = getMinPrecForHoldingFromValue<FromDataType>(
            from_type,
            decimal_type->getScale(),
            avoid_truncate_from_value);
        const bool can_skip = canSkipCheckOverflowForDecimal<FromDataType>(
            from_type,
            decimal_type->getPrec(),
            decimal_type->getScale());
        if (!can_skip)
        {
            // If cannot skip overflow check, we should use int type that can hold both scaled_val and max_val.
            from_scaled_prec = std::max(from_scaled_prec, decimal_type->getPrec());
        }

        // Here we minus 1 to IntPrec::prec to avoid potential overflow.
        // IntPrec denotes the minimum precision of decimals to hold a specific integer type.
        // However, not all decimals with such precision could be held by this integer type.
        // This could happen when calculating the max_value and the multiplication of from_int_val and scale_mul.
        if (from_scaled_prec <= IntPrec<Int32>::prec - 1)
        {
            return createWrapperForDecimal<FromDataType, ToDataType, check_input_null, Int32>(decimal_type, can_skip);
        }
        else if (from_scaled_prec <= IntPrec<Int64>::prec - 1)
        {
            return createWrapperForDecimal<FromDataType, ToDataType, check_input_null, Int64>(decimal_type, can_skip);
        }
        else if (from_scaled_prec <= IntPrec<Int128>::prec - 1)
        {
            return createWrapperForDecimal<FromDataType, ToDataType, check_input_null, Int128>(decimal_type, can_skip);
        }
        else if (from_scaled_prec <= IntPrec<Int256>::prec - 1)
        {
            return createWrapperForDecimal<FromDataType, ToDataType, check_input_null, Int256>(decimal_type, can_skip);
        }
        else
        {
            return createWrapperForDecimal<FromDataType, ToDataType, check_input_null, Int512>(decimal_type, can_skip);
        }
    }

    // Determine can_skip_overflow_check template argument for TiDBConvertToDecimal.
    template <typename FromDataType, typename ToDataType, bool check_input_null, typename CastInternalType>
    WrapperType createWrapperForDecimal(const ToDataType * decimal_type, bool can_skip) const
    {
        using ToFieldType = typename ToDataType::FieldType;
        PrecType prec = decimal_type->getPrec();
        ScaleType scale = decimal_type->getScale();
        if (can_skip)
        {
            return [prec, scale](
                       Block & block,
                       const ColumnNumbers & arguments,
                       const size_t result,
                       bool in_union_,
                       const tipb::FieldType & tidb_tp_,
                       const Context & context_) {
                TiDBConvertToDecimal<FromDataType, ToFieldType, check_input_null, true, CastInternalType>::execute(
                    block,
                    arguments,
                    result,
                    prec,
                    scale,
                    in_union_,
                    tidb_tp_,
                    context_);
            };
        }
        else
        {
            return [prec, scale](
                       Block & block,
                       const ColumnNumbers & arguments,
                       const size_t result,
                       bool in_union_,
                       const tipb::FieldType & tidb_tp_,
                       const Context & context_) {
                TiDBConvertToDecimal<FromDataType, ToFieldType, check_input_null, false, CastInternalType>::execute(
                    block,
                    arguments,
                    result,
                    prec,
                    scale,
                    in_union_,
                    tidb_tp_,
                    context_);
            };
        }
    }

    /// createWrapper creates lambda functions that do the real type conversion job
    template <typename FromDataType, bool check_input_null>
    WrapperType createWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type) const
    {
        /// cast as int
        if (checkDataType<DataTypeUInt64>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToInteger<FromDataType, DataTypeUInt64, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };
        if (checkDataType<DataTypeInt64>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToInteger<FromDataType, DataTypeInt64, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };

        /// cast as decimal
        if (const auto * decimal_type = checkAndGetDataType<DataTypeDecimal32>(to_type.get()))
            return createWrapperForDecimal<FromDataType, DataTypeDecimal32, check_input_null>(from_type, decimal_type);
        if (const auto * decimal_type = checkAndGetDataType<DataTypeDecimal64>(to_type.get()))
            return createWrapperForDecimal<FromDataType, DataTypeDecimal64, check_input_null>(from_type, decimal_type);
        if (const auto * decimal_type = checkAndGetDataType<DataTypeDecimal128>(to_type.get()))
            return createWrapperForDecimal<FromDataType, DataTypeDecimal128, check_input_null>(from_type, decimal_type);
        if (const auto * decimal_type = checkAndGetDataType<DataTypeDecimal256>(to_type.get()))
            return createWrapperForDecimal<FromDataType, DataTypeDecimal256, check_input_null>(from_type, decimal_type);

        /// cast as real
        if constexpr (std::is_same_v<FromDataType, DataTypeFloat32>)
        {
            if (checkDataType<DataTypeFloat32>(to_type.get()) && hasUnsignedFlag(tidb_tp))
                return TiDBConvertToFloat<FromDataType, DataTypeFloat32, check_input_null, true>::execute;
        }
        if (checkDataType<DataTypeFloat64>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                if (hasUnsignedFlag(tidb_tp_))
                {
                    TiDBConvertToFloat<FromDataType, DataTypeFloat64, check_input_null, true>::execute(
                        block,
                        arguments,
                        result,
                        in_union_,
                        tidb_tp_,
                        context_);
                }
                else
                {
                    TiDBConvertToFloat<FromDataType, DataTypeFloat64, check_input_null, false>::execute(
                        block,
                        arguments,
                        result,
                        in_union_,
                        tidb_tp_,
                        context_);
                }
            };
        /// cast as string
        if (checkDataType<DataTypeString>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToString<FromDataType, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };
        /// cast as time
        if (checkDataType<DataTypeMyDate>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToTime<FromDataType, DataTypeMyDate, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };
        if (checkDataType<DataTypeMyDateTime>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToTime<FromDataType, DataTypeMyDateTime, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };

        /// cast as duration
        if (checkDataType<DataTypeMyDuration>(to_type.get()))
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      const size_t result,
                      bool in_union_,
                      const tipb::FieldType & tidb_tp_,
                      const Context & context_) {
                TiDBConvertToDuration<FromDataType, DataTypeMyDuration, check_input_null>::execute(
                    block,
                    arguments,
                    result,
                    in_union_,
                    tidb_tp_,
                    context_);
            };

        // cast to json been implemented in FunctionsJson.h
        throw Exception{"tidb_cast to " + to_type->getName() + " is not supported", ErrorCodes::CANNOT_CONVERT_TYPE};
    }

    template <bool return_nullable>
    static WrapperType createIdentityWrapper()
    {
        return [](Block & block,
                  const ColumnNumbers & arguments,
                  const size_t result,
                  bool,
                  const tipb::FieldType &,
                  const Context &) {
            const auto & arg = block.getByPosition(arguments.front());
            if constexpr (return_nullable)
                block.getByPosition(result).column = makeNullable(arg.column);
            else
                block.getByPosition(result).column = TiDBCast::Input<false>(arg).column;
        };
    }

    template <bool check_input_null>
    WrapperType createWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type) const
    {
        if (checkAndGetDataType<DataTypeUInt8>(from_type.get()))
            return createWrapper<DataTypeUInt8, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeUInt16>(from_type.get()))
            return createWrapper<DataTypeUInt16, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeUInt32>(from_type.get()))
            return createWrapper<DataTypeUInt32, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeUInt64>(from_type.get()))
            return createWrapper<DataTypeUInt64, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeInt8>(from_type.get()))
            return createWrapper<DataTypeInt8, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeInt16>(from_type.get()))
            return createWrapper<DataTypeInt16, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeInt32>(from_type.get()))
            return createWrapper<DataTypeInt32, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeInt64>(from_type.get()))
            return createWrapper<DataTypeInt64, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeFloat32>(from_type.get()))
            return createWrapper<DataTypeFloat32, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeFloat64>(from_type.get()))
            return createWrapper<DataTypeFloat64, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeDecimal32>(from_type.get()))
            return createWrapper<DataTypeDecimal32, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeDecimal64>(from_type.get()))
            return createWrapper<DataTypeDecimal64, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeDecimal128>(from_type.get()))
            return createWrapper<DataTypeDecimal128, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeDecimal256>(from_type.get()))
            return createWrapper<DataTypeDecimal256, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeMyDate>(from_type.get()))
            return createWrapper<DataTypeMyDate, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeMyDateTime>(from_type.get()))
            return createWrapper<DataTypeMyDateTime, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeString>(from_type.get()))
            return createWrapper<DataTypeString, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeEnum8>(from_type.get()))
            return createWrapper<DataTypeEnum8, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeEnum16>(from_type.get()))
            return createWrapper<DataTypeEnum16, check_input_null>(from_type, to_type);
        if (checkAndGetDataType<DataTypeMyDuration>(from_type.get()))
            return createWrapper<DataTypeMyDuration, check_input_null>(from_type, to_type);

        // todo support convert to duration/json type
        throw Exception{
            "tidb_cast from " + from_type->getName() + " to " + to_type->getName() + " is not supported",
            ErrorCodes::CANNOT_CONVERT_TYPE};
    }

    bool isIdentityCast(const DataTypePtr & from_type, const DataTypePtr & to_type) const
    {
        // todo should remove !from_type->isParametric(), because when a type equals to
        //  other type, its parameter should be the same
        // Only floating-point types can hide a change of signedness here. Decimal types are parametric.
        if (in_union && hasUnsignedFlag(tidb_tp) && to_type->isFloatingPoint())
            return false;
        return from_type->equals(*to_type) && !from_type->isParametric() && !from_type->isString();
    }

    WrapperType prepare(const DataTypePtr & from_type, const DataTypePtr & to_type) const
    {
        if (from_type->onlyNull())
        {
            return [](Block & block,
                      const ColumnNumbers & arguments,
                      size_t result,
                      bool,
                      const tipb::FieldType &,
                      const Context &) {
                const auto rows = block.getByPosition(arguments.front()).column->size();
                auto & res = block.getByPosition(result);
                if (rows && !res.type->isNullable())
                    TiDBCast::throwNullToNonNullable();
                res.column = res.type->createColumnConstWithDefaultValue(rows)->convertToFullColumnIfConst();
            };
        }

        const auto from = removeNullable(from_type);
        const auto to = removeNullable(to_type);
        if (isIdentityCast(from, to))
            return to_type->isNullable() ? createIdentityWrapper<true>() : createIdentityWrapper<false>();

        // Only nullable-to-nullable casts need to skip NULL rows in the conversion loop.
        if (from_type->isNullable() && to_type->isNullable())
            return createWrapper<true>(from, to);
        return createWrapper<false>(from, to);
    }
};

class FunctionBuilderTiDBCast : public IFunctionBuilder
{
public:
    static constexpr auto name = "tidb_cast";
    static FunctionBuilderPtr create(const Context & context)
    {
        if (!context.getDAGContext())
        {
            throw Exception("DAGContext should not be nullptr.", ErrorCodes::LOGICAL_ERROR);
        }
        return std::make_shared<FunctionBuilderTiDBCast>(context);
    }

    explicit FunctionBuilderTiDBCast(const Context & context)
        : context(context)
    {}

    String getName() const override { return name; }

    size_t getNumberOfArguments() const override { return 2; }
    void setInUnion(bool in_union_) { in_union = in_union_; }
    void setTiDBFieldType(const tipb::FieldType & tidb_tp_) { tidb_tp = tidb_tp_; }
    bool useDefaultImplementationForNulls() const override { return false; }


protected:
    FunctionBasePtr buildImpl(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & return_type,
        const TiDB::TiDBCollatorPtr &) const override;

    // use the last const string column's value as the return type name, in string representation like "Float64"
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto * type_col = checkAndGetColumnConst<ColumnString>(arguments.back().column.get());
        if (!type_col)
            throw Exception(
                "Second argument to " + getName() + " must be a constant string describing type",
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);

        return DataTypeFactory::instance().get(type_col->getValue<String>());
    }

private:
    // todo support monotonicity
    //template <typename DataType>
    //static auto monotonicityForType(const DataType * const)
    //{
    //    return FunctionTo<DataType>::Type::Monotonic::get;
    //}

    static MonotonicityForRange getMonotonicityInformation(const DataTypePtr &, const IDataType *)
    {
        /*
        if (const auto type = checkAndGetDataType<DataTypeUInt8>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeUInt16>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeUInt32>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeUInt64>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeInt8>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeInt16>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeInt32>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeInt64>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeFloat32>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeFloat64>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeDate>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeDateTime>(to_type))
            return monotonicityForType(type);
        else if (const auto type = checkAndGetDataType<DataTypeString>(to_type))
            return monotonicityForType(type);
        else if (from_type->isEnum())
        {
            if (const auto type = checkAndGetDataType<DataTypeEnum8>(to_type))
                return monotonicityForType(type);
            else if (const auto type = checkAndGetDataType<DataTypeEnum16>(to_type))
                return monotonicityForType(type);
        }
         */
        return {};
    }

    const Context & context;
    bool in_union = false;
    tipb::FieldType tidb_tp;
};

} // namespace DB
