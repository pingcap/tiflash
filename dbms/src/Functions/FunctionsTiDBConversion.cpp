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

#include <Common/UTF8Helpers.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsTiDBConversion.h>
#include <Poco/Unicode.h>

#include <charconv>

namespace DB
{
namespace TiDBCast
{
namespace
{
std::string_view trimSpace(std::string_view value)
{
    // strings.TrimSpace in TiDB includes Unicode separators and NEXT LINE.
    const auto space_length = [](std::string_view text) -> size_t {
        const auto c = static_cast<UInt8>(text.front());
        if (c < 0x80)
            return c == ' ' || (c >= '\t' && c <= '\r');
        const auto [code, length] = UTF8::utf8Decode(text.data(), text.size());
        return code != UTF8::UTF8_Error && (code == 0x85 || Poco::Unicode::isSpace(code)) ? length : 0;
    };
    while (!value.empty())
    {
        const auto length = space_length(value);
        if (!length)
            break;
        value.remove_prefix(length);
    }
    while (!value.empty())
    {
        size_t pos = value.size() - 1;
        while (pos && UTF8::isContinuationOctet(value[pos]))
            --pos;
        if (space_length(value.substr(pos)) != value.size() - pos)
            break;
        value.remove_suffix(value.size() - pos);
    }
    return value;
}

// Only decimal syntax is accepted. In particular, strtod would also accept hex, NaN and Inf.
struct Number
{
    bool negative = false;
    std::string_view integer;
    std::string_view fraction;
    Int64 exponent = 0;
    bool trailing_e = false;
    size_t consumed = 0;
};

Number scanNumber(std::string_view value)
{
    Number number;
    size_t pos = 0;
    const auto match = [&](char c) {
        if (pos == value.size() || value[pos] != c)
            return false;
        ++pos;
        return true;
    };
    const auto digits = [&] {
        const auto begin = pos;
        while (pos < value.size() && value[pos] >= '0' && value[pos] <= '9')
            ++pos;
        return value.substr(begin, pos - begin);
    };

    number.negative = match('-');
    if (!number.negative)
        match('+');
    number.integer = digits();
    if (match('.'))
        number.fraction = digits();
    if (number.integer.empty() && number.fraction.empty())
        return number;

    number.consumed = pos;
    if (match('e') || match('E'))
    {
        number.trailing_e = pos == value.size();
        const bool negative_exp = match('-');
        if (!negative_exp)
            match('+');
        const auto exponent = digits();
        if (!exponent.empty())
        {
            // Saturate before multiplying. Never allocate or loop proportionally to the exponent.
            for (const char c : exponent)
                number.exponent = std::min<Int64>(std::numeric_limits<Int32>::max(), number.exponent * 10 + (c - '0'));
            if (negative_exp)
                number.exponent = -number.exponent;
            number.consumed = pos;
        }
    }
    return number;
}
} // namespace

MyDateTime roundTime(MyDateTime value, int fsp)
{
    if (!value.micro_second || fsp == 6)
        return value;
    const auto unit = pow10[6 - fsp];
    const auto rounded = (value.micro_second + unit / 2) / unit * unit;
    if (rounded < 1000000)
    {
        value.micro_second = rounded;
        return value;
    }

    // TiDB can round the clock on a partial date, but cannot advance it to another day.
    if (value.hour == 23 && value.minute == 59 && value.second == 59)
    {
        if (value.month == 0 || !value.isValid(false, false))
            throw TiFlashException("Invalid date while rounding time", Errors::Types::WrongValue);
        // TiDB's Time.RoundFrac can produce a five-digit year. The integer target can represent it.
        if (value.year == 9999 && value.month == 12 && value.day == 31)
            return MyDateTime(10000, 1, 1, 0, 0, 0, 0);
    }
    value.micro_second = 0;
    if (value.toPackedUInt() == 0)
        value.second = 1;
    else
        value = MyDateTime(addSeconds(value.toPackedUInt(), 1));
    return value;
}

UInt64 parseInteger(StringRef input, bool to_unsigned, bool in_union, DAGContext & dag)
{
    auto value = trimSpace({input.data, input.size});
    const bool negative = value.size() > 1 && value.front() == '-';
    if (negative && in_union && to_unsigned)
        return 0;
    if (negative || (!value.empty() && value.front() == '+'))
        value.remove_prefix(1);
    if (value.empty())
    {
        dag.handleTruncateError("cast string as integer");
        return 0;
    }

    // TiDB parses positive text into uint64 even for a SIGNED target.
    UInt64 magnitude = 0;
    const auto * const end = value.data() + value.size();
    const auto [ptr, ec] = std::from_chars(value.data(), end, magnitude);
    if (ptr != end)
        dag.handleTruncateError("cast string as integer");
    constexpr UInt64 min_magnitude = UInt64{1} << 63;
    if (ec == std::errc::result_out_of_range || (negative && magnitude > min_magnitude))
    {
        dag.handleOverflowError("cast string as integer");
        return negative ? min_magnitude : std::numeric_limits<UInt64>::max();
    }
    if (negative && to_unsigned)
        dag.appendWarning("Cast negative integer to unsigned");
    if (!negative && !to_unsigned && magnitude >= min_magnitude)
        dag.appendWarning("Cast unsigned integer to signed");
    return negative ? -magnitude : magnitude;
}

Float64 parseReal(StringRef input, DAGContext & dag)
{
    const auto value = trimSpace({input.data, input.size});
    if (value.empty())
        return 0;
    const auto number = scanNumber(value);
    const auto tail = value.substr(number.consumed);
    // TiDB's getValidFloatPrefix accepts a final 'e' and stops at NUL.
    if (!number.consumed || (!tail.empty() && tail.front() != '\0' && !number.trailing_e))
        dag.handleTruncateError("Truncated incorrect DOUBLE value");
    if (!number.consumed)
        return 0;
    const auto result = std::strtod(String(value.substr(0, number.consumed)).c_str(), nullptr);
    if (std::isinf(result))
    {
        dag.handleOverflowError("Truncated incorrect DOUBLE value");
        return std::copysign(std::numeric_limits<Float64>::max(), result);
    }
    return result;
}

// CastIntAsDecimal reinterprets a negative signed source as uint64 outside UNION.
// Its magnitude can exceed the precision assumed by the signed multiplication fast path.
Int256 negativeIntToUnsignedDecimal(Int64 value, PrecType precision, ScaleType scale, DAGContext & dag)
{
    const Int256 scaled = Int256(static_cast<UInt64>(value)) * getScaleMultiplier<Int256>(scale);
    const auto limit = DecimalMaxValue::get(precision);
    if (scaled > limit)
        dag.handleOverflowError("cast int to decimal");
    return std::min(scaled, limit);
}

Int256 parseDecimal(
    std::string_view input,
    PrecType precision,
    ScaleType scale,
    DAGContext & dag,
    bool from_real,
    bool clip_negative)
{
    const auto value = trimSpace(input);
    if (clip_negative && !value.empty() && value.front() == '-')
        return 0;
    auto number = scanNumber(value);
    if (!number.consumed || number.consumed != value.size())
        dag.handleTruncateError("cast string as decimal");
    if (!number.consumed)
        return 0;

    // MyDecimal stores nine groups of nine digits, with the point between groups.
    // FromString can truncate before ProduceDecWithSpecifiedTp rounds to the target scale.
    const auto words = [](Int64 digits) {
        return digits > 0 ? (digits + 8) / 9 : 0;
    };
    const Int64 integer_words = words(number.integer.size());
    if (integer_words > 9)
    {
        // FromString retains the low 81 integer digits and skips the exponent on overflow.
        dag.handleOverflowError("cast string as decimal");
        number.integer = number.integer.substr(number.integer.size() - 81);
        number.fraction = {};
        number.exponent = 0;
    }
    else if (integer_words + words(number.fraction.size()) > 9)
    {
        dag.handleTruncateError("cast string as decimal");
        number.fraction = number.fraction.substr(0, (9 - integer_words) * 9);
    }
    if (!from_real && number.exponent < std::numeric_limits<Int32>::min() / 2)
        dag.handleTruncateError("cast string as decimal");

    // Index the significant digits without materializing an expanded exponent.
    const Int64 integer_size = number.integer.size();
    const Int64 size = integer_size + number.fraction.size();
    const auto digit = [&](Int64 i) {
        if (i < 0 || i >= size)
            return 0;
        return (i < integer_size ? number.integer[i] : number.fraction[i - integer_size]) - '0';
    };
    const auto & max_value = DecimalMaxValue::get(precision);
    if (number.exponent > std::numeric_limits<Int32>::max() / 2)
    {
        dag.handleOverflowError("cast to decimal");
        return number.negative ? -max_value : max_value;
    }

    const Int64 point = integer_size + number.exponent;
    const Int64 cut = point + scale;
    Int64 first = 0;
    while (first < size && !digit(first))
        ++first;
    if (first == size)
        return 0;

    Int64 last = size;
    while (last > first && !digit(last - 1))
        --last;
    if (!from_real && number.exponent && words(point - first) + words(last - point) > 9 && point - first <= 81)
        dag.handleTruncateError("cast string as decimal");
    Int256 result = 0;
    if (cut - first <= precision)
    {
        for (Int64 i = first; i < cut; ++i)
            result = result * 10 + digit(i);
        if (digit(cut) >= 5)
            ++result;
    }
    // ProduceDecWithSpecifiedTp checks precision after half-up rounding.
    if (cut - first > precision || result > max_value)
    {
        dag.handleOverflowError("cast to decimal");
        result = max_value;
    }
    else if (cut < last)
        dag.appendWarning("Truncate in cast to decimal");
    return number.negative ? -result : result;
}
} // namespace TiDBCast

void registerFunctionsTiDBConversion(FunctionFactory & factory)
{
    factory.registerFunction<FunctionBuilderTiDBCast>();
}

FunctionBasePtr FunctionBuilderTiDBCast::buildImpl(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & return_type,
    const TiDB::TiDBCollatorPtr &) const
{
    DataTypes data_types(arguments.size());

    for (size_t i = 0; i < arguments.size(); ++i)
        data_types[i] = arguments[i].type;

    auto monotonicity = getMonotonicityInformation(arguments.front().type, return_type.get());
    return std::make_shared<FunctionTiDBCast<>>(
        context,
        name,
        std::move(monotonicity),
        data_types,
        return_type,
        in_union,
        tidb_tp);
}


} // namespace DB
