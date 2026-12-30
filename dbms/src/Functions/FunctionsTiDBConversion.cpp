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

// Port of TiDB's pkg/types/convert.go getValidFloatPrefix for CAST (isFuncCast = true).
// Keep the last complete prefix separate from the scan position until the exponent has a digit.
std::string_view getValidFloatPrefix(std::string_view value, DAGContext & dag)
{
    if (value.empty())
        return "0";

    bool saw_dot = false;
    bool saw_digit = false;
    size_t valid_len = 0;
    size_t exponent_pos = std::string_view::npos;
    for (size_t i = 0; i < value.size(); ++i)
    {
        const char c = value[i];
        if (c == '+' || c == '-')
        {
            if (i != 0 && i - 1 != exponent_pos)
                break;
        }
        else if (c == '.')
        {
            if (saw_dot || exponent_pos != std::string_view::npos)
                break;
            saw_dot = true;
            if (saw_digit)
                valid_len = i + 1;
        }
        else if (c == 'e' || c == 'E')
        {
            if (!saw_digit || exponent_pos != std::string_view::npos)
                break;
            exponent_pos = i;
            // TiDB accepts a final 'e' without a truncation warning.
            if (i + 1 == value.size())
                return value.substr(0, i);
        }
        else if (c == '\0')
        {
            // BINARY padding can follow an incomplete exponent such as "2e+".
            value = value.substr(0, valid_len);
            break;
        }
        else if (c < '0' || c > '9')
            break;
        else
        {
            saw_digit = true;
            valid_len = i + 1;
        }
    }
    if (valid_len == 0 || valid_len != value.size())
        dag.handleTruncateError("Truncated incorrect DOUBLE value");
    return valid_len ? value.substr(0, valid_len) : "0";
}

struct DecimalSignificand
{
    bool negative = false;
    std::string_view integer;
    std::string_view fraction;
    size_t consumed = 0;
};

DecimalSignificand scanDecimalSignificand(std::string_view value)
{
    DecimalSignificand number;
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
    if (!number.integer.empty() || !number.fraction.empty())
        number.consumed = pos;
    return number;
}

enum class DecimalError
{
    None,
    Truncated,
    BadNumber,
    Overflow,
};

// TiDB types.strToInt keeps the prefix on truncation. It returns zero on UInt64
// overflow and a signed limit if only the conversion to Int64 overflowed.
std::pair<Int64, DecimalError> parseDecimalExponent(std::string_view text)
{
    text = trimSpace(text);
    const bool negative = text.starts_with('-');
    if (negative || text.starts_with('+'))
        text.remove_prefix(1);
    if (text.empty())
        return {0, DecimalError::Truncated};

    UInt64 magnitude = 0;
    const auto * end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, magnitude);
    if (ec == std::errc::result_out_of_range)
        return {0, DecimalError::BadNumber};
    constexpr UInt64 limit = UInt64{1} << 63;
    if (!negative && magnitude >= limit)
        return {std::numeric_limits<Int64>::max(), DecimalError::BadNumber};
    const auto error = ptr == end ? DecimalError::None : DecimalError::Truncated;
    if (negative && magnitude >= limit)
        return {std::numeric_limits<Int64>::min(), magnitude == limit ? error : DecimalError::BadNumber};
    const auto value = static_cast<Int64>(magnitude);
    return {negative ? -value : value, error};
}
} // namespace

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
    const auto prefix = getValidFloatPrefix(trimSpace({input.data, input.size}), dag);
    const auto result = std::strtod(String(prefix).c_str(), nullptr);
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
    auto number = scanDecimalSignificand(value);
    if (!number.consumed)
    {
        dag.handleTruncateError("cast string as decimal");
        return 0;
    }

    // MyDecimal stores nine groups of nine digits, with the point between groups.
    // FromString can truncate before ProduceDecWithSpecifiedTp rounds to the target scale.
    const auto words = [](Int64 digits) {
        return digits > 0 ? (digits + 8) / 9 : 0;
    };
    auto error = DecimalError::None;
    const Int64 integer_words = words(number.integer.size());
    if (integer_words > 9)
    {
        // FromString retains the low 81 integer digits and skips the exponent on overflow.
        error = DecimalError::Overflow;
        number.integer = number.integer.substr(number.integer.size() - 81);
        number.fraction = {};
    }
    else if (integer_words + words(number.fraction.size()) > 9)
    {
        error = DecimalError::Truncated;
        number.fraction = number.fraction.substr(0, (9 - integer_words) * 9);
    }

    Int64 exponent = 0;
    const auto tail = value.substr(number.consumed);
    if (tail.starts_with('e') || tail.starts_with('E'))
    {
        const auto [shift, err] = parseDecimalExponent(tail.substr(1));
        if (err != DecimalError::None)
            error = err;
        // MyDecimal.FromString clears the significand (including its sign) before checking the shift.
        if (err == DecimalError::BadNumber)
            number = {};
        if (shift > std::numeric_limits<Int32>::max() / 2)
        {
            dag.handleOverflowError("cast to decimal");
            const auto & limit = DecimalMaxValue::get(precision);
            return number.negative ? -limit : limit;
        }
        if (error != DecimalError::Overflow)
        {
            if (shift < std::numeric_limits<Int32>::min() / 2)
            {
                dag.handleTruncateError("cast string as decimal");
                return 0;
            }
            exponent = shift;
        }
    }
    else if (!tail.empty())
        error = DecimalError::Truncated;

    if (error == DecimalError::Overflow)
        dag.handleOverflowError("cast string as decimal");
    else if (error != DecimalError::None)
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
    const Int64 point = integer_size + exponent;
    const Int64 cut = point + scale;
    Int64 first = 0;
    while (first < size && !digit(first))
        ++first;
    if (first == size)
        return 0;

    Int64 last = size;
    while (last > first && !digit(last - 1))
        --last;
    int rounding_digit = digit(cut);
    const Int64 shift_cut = point + (9 - words(point - first)) * 9;
    if (!from_real && exponent && point - first <= 81 && last > shift_cut)
    {
        dag.handleTruncateError("cast string as decimal");
        // MyDecimal.Shift rounds to the available fractional words before the target scale.
        // Only a carry through all intervening nines can change the final rounding decision.
        bool carry = digit(shift_cut) >= 5;
        for (Int64 i = shift_cut - 1; carry && i > cut; --i)
            carry = digit(i) == 9;
        if (carry)
            ++rounding_digit;
    }
    Int256 result = 0;
    if (cut - first <= precision)
    {
        for (Int64 i = first; i < cut; ++i)
            result = result * 10 + digit(i);
        if (rounding_digit >= 5)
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
