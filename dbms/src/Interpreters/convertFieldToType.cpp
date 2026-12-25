// Modified from: https://github.com/ClickHouse/ClickHouse/blob/30fcaeb2a3fff1bf894aae9c776bed7fd83f783f/dbms/src/Interpreters/convertFieldToType.cpp
//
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

#include <Common/FieldVisitors.h>
#include <Common/MyTime.h>
#include <Common/NaNUtils.h>
#include <Common/typeid_cast.h>
#include <Core/AccurateComparison.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeMyDate.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/Buffer/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/convertFieldToType.h>


namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int TYPE_MISMATCH;
} // namespace ErrorCodes


/** Checking for a `Field from` of `From` type falls to a range of values of type `To`.
  * `From` and `To` - numeric types. They can be floating-point types.
  * `From` is one of UInt64, Int64, Float64,
  *  whereas `To` can also be 8, 16, 32 bit.
  *
  * If falls into a range, then `from` is converted to the `Field` closest to the `To` type.
  * If not, return Field(Null).
  */

namespace
{
template <typename From, typename To>
Field convertNumericTypeImpl(const Field & from)
{
    From value = from.get<From>();

    /// Note that NaNs doesn't compare equal to anything, but they are still in range of any Float type.
    if (isNaN(value) && std::is_floating_point_v<To>)
        return value;

    if (!accurate::equalsOp(value, static_cast<To>(value)))
        return {};

    return Field(static_cast<typename NearestFieldType<To>::Type>(value));
}

template <typename From, typename To>
Field convertDecimalTypeImpl(const Field & from)
{
    const auto & decimal_field = from.safeGet<DecimalField<From>>();
    // FIXME:: There is some bugs when `to` is int;
    return Field(static_cast<typename NearestFieldType<To>::Type>(static_cast<To>(decimal_field)));
}

template <typename To>
Field convertNumericType(const Field & from, const IDataType & type)
{
    if (from.getType() == Field::Types::UInt64)
        return convertNumericTypeImpl<UInt64, To>(from);
    if (from.getType() == Field::Types::Int64)
        return convertNumericTypeImpl<Int64, To>(from);
    if (from.getType() == Field::Types::Float64)
        return convertNumericTypeImpl<Float64, To>(from);
    if (from.getType() == Field::Types::Decimal32)
        return convertDecimalTypeImpl<Decimal32, To>(from);
    if (from.getType() == Field::Types::Decimal64)
        return convertDecimalTypeImpl<Decimal64, To>(from);
    if (from.getType() == Field::Types::Decimal128)
        return convertDecimalTypeImpl<Decimal128, To>(from);
    if (from.getType() == Field::Types::Decimal256)
        return convertDecimalTypeImpl<Decimal256, To>(from);

    throw Exception(
        "Type mismatch in IN or VALUES section. Expected: " + type.getName()
            + ". Got: " + Field::Types::toString(from.getType()),
        ErrorCodes::TYPE_MISMATCH);
}

template <typename From, typename To>
Field convertIntToDecimalType(const Field & from, const To & type)
{
    using FieldType = typename To::FieldType;

    From value = from.get<From>();

    FieldType scaled_value
        = getScaleMultiplier<FieldType>(type.getScale()) * static_cast<typename FieldType::NativeType>(value);
    return DecimalField<FieldType>(scaled_value, type.getScale());
}

template <typename T>
Field convertStringToDecimalType(const Field & from, const DataTypeDecimal<T> & type)
{
    using FieldType = typename DataTypeDecimal<T>::FieldType;

    const auto & str_value = from.get<String>();
    T value = type.parseFromString(str_value);
    return DecimalField<FieldType>(value, type.getScale());
}

template <typename From, typename To>
Field convertDecimalToDecimalType(const Field & from, const DataTypeDecimal<To> & type)
{
    // TODO:: Refine this, Consider overflow!!
    if constexpr (sizeof(From) <= sizeof(To))
    {
        const auto & field = from.get<DecimalField<From>>();
        if (field.getScale() <= type.getScale())
        {
            ScaleType scale = type.getScale() - field.getScale();
            using ResultType = typename To::NativeType;
            auto scaler = getScaleMultiplier<To>(scale);
            ResultType result = static_cast<ResultType>(field.getValue().value) * scaler;
            return DecimalField<To>(To(result), type.getScale());
        }
    }
    throw Exception(
        "Type mismatch in IN or VALUES section. Expected: " + type.getName()
            + ". Got: " + Field::Types::toString(from.getType()),
        ErrorCodes::TYPE_MISMATCH);
}

template <typename To>
Field convertDecimalType(const Field & from, const To & type)
{
    if (from.getType() == Field::Types::UInt64)
        return convertIntToDecimalType<UInt64>(from, type);
    if (from.getType() == Field::Types::Int64)
        return convertIntToDecimalType<Int64>(from, type);
    if (from.getType() == Field::Types::String)
        return convertStringToDecimalType(from, type);
    if (from.getType() == Field::Types::Decimal32)
        return convertDecimalToDecimalType<Decimal32>(from, type);
    if (from.getType() == Field::Types::Decimal64)
        return convertDecimalToDecimalType<Decimal64>(from, type);
    if (from.getType() == Field::Types::Decimal128)
        return convertDecimalToDecimalType<Decimal128>(from, type);
    if (from.getType() == Field::Types::Decimal256)
        return convertDecimalToDecimalType<Decimal256>(from, type);

    throw Exception(
        "Type mismatch in IN or VALUES section. Expected: " + type.getName()
            + ". Got: " + Field::Types::toString(from.getType()),
        ErrorCodes::TYPE_MISMATCH);
}

DayNum stringToDate(const String & s)
{
    ReadBufferFromString in(s);
    DayNum date{};

    readDateText(date, in);
    if (!in.eof())
        throw Exception("String is too long for Date: " + s);

    return date;
}

UInt64 stringToDateTime(const String & s)
{
    ReadBufferFromString in(s);
    time_t date_time{};

    readDateTimeText(date_time, in);
    if (!in.eof())
        throw Exception("String is too long for DateTime: " + s);

    return static_cast<UInt64>(date_time);
}

UInt128 stringToUUID(const String & s)
{
    ReadBufferFromString in(s);
    UUID uuid;

    readText(uuid, in);
    if (!in.eof())
        throw Exception("String is too long for UUID: " + s);

    return UInt128(uuid);
}


Field convertFieldToTypeImpl(const Field & src, const IDataType & type)
{
    if (type.isValueRepresentedByNumber())
    {
        if (typeid_cast<const DataTypeUInt8 *>(&type))
            return convertNumericType<UInt8>(src, type);
        if (typeid_cast<const DataTypeUInt16 *>(&type))
            return convertNumericType<UInt16>(src, type);
        if (typeid_cast<const DataTypeUInt32 *>(&type))
            return convertNumericType<UInt32>(src, type);
        if (typeid_cast<const DataTypeUInt64 *>(&type))
            return convertNumericType<UInt64>(src, type);
        if (typeid_cast<const DataTypeInt8 *>(&type))
            return convertNumericType<Int8>(src, type);
        if (typeid_cast<const DataTypeInt16 *>(&type))
            return convertNumericType<Int16>(src, type);
        if (typeid_cast<const DataTypeInt32 *>(&type))
            return convertNumericType<Int32>(src, type);
        if (typeid_cast<const DataTypeInt64 *>(&type))
            return convertNumericType<Int64>(src, type);
        if (typeid_cast<const DataTypeFloat32 *>(&type))
            return convertNumericType<Float32>(src, type);
        if (typeid_cast<const DataTypeFloat64 *>(&type))
            return convertNumericType<Float64>(src, type);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal32 *>(&type))
            return convertDecimalType(src, *ptype);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal64 *>(&type))
            return convertDecimalType(src, *ptype);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal128 *>(&type))
            return convertDecimalType(src, *ptype);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal256 *>(&type))
            return convertDecimalType(src, *ptype);

        const bool is_date = typeid_cast<const DataTypeDate *>(&type);
        const bool is_my_date = typeid_cast<const DataTypeMyDate *>(&type);
        const bool is_duration = typeid_cast<const DataTypeMyDuration *>(&type);
        bool is_datetime = false;
        bool is_my_datetime = false;
        bool is_enum = false;
        bool is_uuid = false;

        if (!is_date && !is_my_date && !is_duration)
            if (!(is_datetime = typeid_cast<const DataTypeDateTime *>(&type)))
                if (!(is_my_datetime = typeid_cast<const DataTypeMyDateTime *>(&type)))
                    if (!(is_uuid = typeid_cast<const DataTypeUUID *>(&type)))
                        if (!(is_enum = dynamic_cast<const IDataTypeEnum *>(&type)))
                            throw Exception{
                                "Logical error: unknown numeric type " + type.getName(),
                                ErrorCodes::LOGICAL_ERROR};

        /// Numeric values for Enums should not be used directly in IN section
        if (src.getType() == Field::Types::Int64 && !is_enum)
            return src;
        if (src.getType() == Field::Types::UInt64 && !is_enum)
            return src;

        if (src.getType() == Field::Types::String)
        {
            if (is_date)
            {
                /// Convert 'YYYY-MM-DD' Strings to Date
                return static_cast<UInt64>(stringToDate(src.get<const String &>()));
            }
            else if (is_my_date || is_my_datetime)
            {
                /// Convert 'YYYY-MM-DD' Strings to Date
                return (parseMyDateTime(src.get<const String &>()));
            }
            else if (is_datetime)
            {
                /// Convert 'YYYY-MM-DD hh:mm:ss' Strings to DateTime
                return stringToDateTime(src.get<const String &>());
            }
            else if (is_uuid)
            {
                return stringToUUID(src.get<const String &>());
            }
            else if (is_enum)
            {
                /// Convert String to Enum's value
                return dynamic_cast<const IDataTypeEnum &>(type).castToValue(src);
            }
        }

        /// TiDB encodes an enum literal as its numeric value, so a numeric field
        /// may also be converted to an enum. The value is kept as the enum's value.
        if (is_enum && (src.getType() == Field::Types::Int64 || src.getType() == Field::Types::UInt64))
            return dynamic_cast<const IDataTypeEnum &>(type).castToValue(src);
    }
    else if (type.isStringOrFixedString())
    {
        if (src.getType() == Field::Types::String)
            return src;
    }
    else if (const auto * type_array = typeid_cast<const DataTypeArray *>(&type))
    {
        if (src.getType() == Field::Types::Array)
        {
            const auto nested_type = removeNullable(type_array->getNestedType());

            const auto & src_arr = src.get<Array>();
            size_t src_arr_size = src_arr.size();

            Array res(src_arr_size);
            for (size_t i = 0; i < src_arr_size; ++i)
                res[i] = convertFieldToType(src_arr[i], *nested_type);

            return res;
        }
    }
    else if (const auto * type_tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        if (src.getType() == Field::Types::Tuple)
        {
            const TupleBackend & src_tuple = src.get<Tuple>();
            size_t src_tuple_size = src_tuple.size();
            size_t dst_tuple_size = type_tuple->getElements().size();

            if (dst_tuple_size != src_tuple_size)
                throw Exception(
                    "Bad size of tuple in IN or VALUES section. Expected size: " + toString(dst_tuple_size)
                        + ", actual size: " + toString(src_tuple_size),
                    ErrorCodes::TYPE_MISMATCH);

            TupleBackend res(dst_tuple_size);
            for (size_t i = 0; i < dst_tuple_size; ++i)
                res[i] = convertFieldToType(src_tuple[i], *type_tuple->getElements()[i]);

            return res;
        }
    }

    throw Exception(
        "Type mismatch in IN or VALUES section. Expected: " + type.getName()
            + ". Got: " + Field::Types::toString(src.getType()),
        ErrorCodes::TYPE_MISMATCH);
}

} // namespace

Field convertFieldToType(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint)
{
    if (from_value.isNull())
        return from_value;

    if (from_type_hint && from_type_hint->equals(to_type))
        return from_value;

    if (to_type.isNullable())
    {
        const auto & nullable_type = static_cast<const DataTypeNullable &>(to_type);
        const auto & nested_type = nullable_type.getNestedType();
        return convertFieldToTypeImpl(from_value, *nested_type);
    }
    else
        return convertFieldToTypeImpl(from_value, to_type);
}
} // namespace DB
