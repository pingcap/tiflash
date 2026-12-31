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
String trim(const StringRef & value)
{
    StringRef ret;
    ret.size = 0;
    size_t start = 0;
    static std::unordered_set<char> spaces{'\t', '\n', '\v', '\f', '\r', ' '};
    for (; start < value.size; start++)
    {
        if (!spaces.count(value.data[start]))
            break;
    }
    size_t end = value.size;
    for (; start < end; end--)
    {
        if (!spaces.count(value.data[end - 1]))
            break;
    }
    if (start >= end)
        return ret.toString();
    ret.data = value.data + start;
    ret.size = end - start;
    return ret.toString();
}

namespace TiDBCast
{
namespace
{
// Match Go's strings.TrimSpace. Check trailing whitespace only if the number ends early.
std::string_view trimLeadingSpace(std::string_view value)
{
    while (!value.empty())
    {
        const auto c = static_cast<UInt8>(value.front());
        if likely (c < 0x80)
        {
            if (c != ' ' && (c < '\t' || c > '\r'))
                break;
            value.remove_prefix(1);
        }
        else
        {
            const auto [code, length] = UTF8::utf8Decode(value.data(), value.size());
            if (code == UTF8::UTF8_Error || (code != 0x85 && !Poco::Unicode::isSpace(code)))
                break;
            value.remove_prefix(length);
        }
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
        if likely (c >= '0' && c <= '9')
        {
            saw_digit = true;
            valid_len = i + 1;
        }
        else if (c == '+' || c == '-')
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
        }
        else if (c == '\0')
        {
            // BINARY padding can follow an incomplete exponent such as "2e+".
            value = value.substr(0, valid_len);
            break;
        }
        else
            break;
    }
    if likely (valid_len && valid_len == value.size())
        return value;

    // TiDB accepts a single final 'e' after trimming, but not an incomplete signed exponent.
    auto tail = value.substr(valid_len);
    if (valid_len == exponent_pos)
        tail.remove_prefix(1);
    if (valid_len == 0 || !trimLeadingSpace(tail).empty())
        dag.handleTruncateError("Truncated incorrect DOUBLE value");
    return valid_len ? value.substr(0, valid_len) : "0";
}
} // namespace

UInt64 parseInteger(StringRef input, bool to_unsigned, bool in_union, DAGContext & dag)
{
    auto value = trimLeadingSpace({input.data, input.size});
    // A minus followed only by whitespace is a lone sign, even in an unsigned UNION.
    const bool negative = value.starts_with('-') && !trimLeadingSpace(value.substr(1)).empty();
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
    if unlikely (ptr != end && (ptr == value.data() || !trimLeadingSpace({ptr, end}).empty()))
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

Float64 parseReal(const ColumnString & column, size_t row, DAGContext & dag)
{
    const auto input = column.getDataAt(row);
    const auto value = trimLeadingSpace({input.data, input.size});
    const auto prefix = getValidFloatPrefix(value, dag);
    // ColumnString terminates each row with NUL. Only a truncated prefix needs its own terminator.
    const auto result = likely(prefix.size() == value.size()) ? std::strtod(prefix.data(), nullptr)
                                                              : std::strtod(String(prefix).c_str(), nullptr);
    if (std::isinf(result))
    {
        dag.handleOverflowError("Truncated incorrect DOUBLE value");
        return std::copysign(std::numeric_limits<Float64>::max(), result);
    }
    return result;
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
