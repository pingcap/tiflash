// Modified from: https://github.com/ClickHouse/ClickHouse/blob/30fcaeb2a3fff1bf894aae9c776bed7fd83f783f/dbms/src/DataTypes/DataTypeEnum.h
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

#pragma once

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Common/HashTable/HashMap.h>
#include <DataTypes/IDataType.h>
#include <TiDB/Collation/Collator.h>

#include <limits>
#include <optional>
#include <unordered_map>
#include <vector>


namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}


class IDataTypeEnum : public IDataType
{
public:
    virtual Field castToName(const Field & value_or_name) const = 0;
    virtual Field castToValue(const Field & value_or_name) const = 0;

    /// Check whether the string exactly matches an element name. Used by membership
    /// conversion (e.g. native IN set), where an unknown name must not match any row.
    /// The match is byte-exact and doesn't consider collation, since the native path has no
    /// collator. TiDB's DAG/MPP path casts the enum to String before IN (the least supertype
    /// of Enum and String is String), so it never relies on this check.
    virtual bool hasElementName(StringRef name) const = 0;

    /// Non-throwing name lookup by the numeric value of an element. Values that don't
    /// correspond to any element (including the invalid value 0) are represented as an
    /// empty string, which is the same as TiDB. Used to compare enum values by name.
    virtual StringRef getNameForValueOrEmpty(Int64 value) const = 0;

    /// Materialize the enum column as a String column that contains the names of the elements.
    /// It follows TiDB's semantics: the value 0 and values without a corresponding element
    /// are converted to an empty string. Used by string contexts, e.g. comparison and order by.
    virtual ColumnPtr convertToNameColumn(const IColumn & column) const = 0;

    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return false; }
    bool isValueRepresentedByNumber() const override { return true; }
    bool isValueRepresentedByInteger() const override { return true; }
    bool isValueUnambiguouslyRepresentedInContiguousMemoryRegion() const override { return true; }
    bool haveMaximumSizeOfValue() const override { return true; }
    bool isCategorial() const override { return true; }
    bool isEnum() const override { return true; }
    bool canBeInsideNullable() const override { return true; }
    bool isComparable() const override { return true; }
};


template <typename Type>
class DataTypeEnum final : public IDataTypeEnum
{
public:
    using FieldType = Type;
    using ColumnType = ColumnVector<FieldType>;
    using Value = std::pair<std::string, FieldType>;
    using Values = std::vector<Value>;
    using NameToValueMap = HashMap<StringRef, FieldType, StringRefHash>;
    using ValueToNameMap = std::unordered_map<FieldType, StringRef>;

    static constexpr bool is_parametric = true;

private:
    Values values;
    NameToValueMap name_to_value_map;
    ValueToNameMap value_to_name_map;
    std::string name;

    TypeIndex getTypeId() const override { return sizeof(FieldType) == 1 ? TypeIndex::Enum8 : TypeIndex::Enum16; }

    static std::string generateName(const Values & values);
    void fillMaps();

public:
    explicit DataTypeEnum(const Values & values_);

    const Values & getValues() const { return values; }
    std::string getName() const override { return name; }
    const char * getFamilyName() const override;

    bool hasElementName(StringRef name) const override
    {
        return name_to_value_map.find(name) != std::end(name_to_value_map);
    }

    /// Check whether the value is one of the enum's defined numeric values.
    bool hasValue(UInt64 value) const
    {
        if (value > static_cast<UInt64>(std::numeric_limits<FieldType>::max()))
            return false;
        return value_to_name_map.find(static_cast<FieldType>(value)) != value_to_name_map.end();
    }

    StringRef getNameForValue(const FieldType & value) const
    {
        const auto it = value_to_name_map.find(value);
        if (it == std::end(value_to_name_map))
        {
            if (!value)
                return {};

            throw Exception{
                "Unexpected value " + toString(value) + " for type " + getName(),
                ErrorCodes::LOGICAL_ERROR};
        }

        return it->second;
    }

    /// Non-throwing version of getNameForValue. Values that don't correspond to any
    /// element (including the invalid value 0) are represented as an empty string,
    /// which is the same as TiDB.
    StringRef getNameForValueOrEmpty(Int64 value) const override
    {
        const auto converted = static_cast<FieldType>(value);
        if (static_cast<Int64>(converted) != value)
            return StringRef("", 0);

        const auto it = value_to_name_map.find(converted);
        if (it == std::end(value_to_name_map))
            return StringRef("", 0);
        return it->second;
    }

    /// Find the value of an element by name. If `collator` is not null, the name is
    /// matched according to the collation, which is the same as TiDB's `ParseEnumName`.
    /// Returns std::nullopt if the name doesn't match any element.
    std::optional<FieldType> tryGetValue(StringRef name, const TiDB::TiDBCollatorPtr & collator = nullptr) const
    {
        const auto it = name_to_value_map.find(name);
        if (it != std::end(name_to_value_map))
            return it->getMapped();

        /// The name may be equal to some element under the given collation even if
        /// it is not byte-equal, e.g. when the collation is case-insensitive or ignores
        /// trailing spaces. This is the same as TiDB's `ParseEnumName`.
        if (collator != nullptr)
        {
            for (const auto & element : values)
            {
                if (collator->compare(element.first.data(), element.first.size(), name.data, name.size) == 0)
                    return element.second;
            }
        }

        return std::nullopt;
    }

    /// Same as tryGetValue, but returns 0 if the name doesn't match any element.
    /// TiDB treats such a value as an invalid enum value.
    FieldType getValueOrZero(StringRef name, const TiDB::TiDBCollatorPtr & collator = nullptr) const
    {
        const auto value = tryGetValue(name, collator);
        return value.has_value() ? *value : 0;
    }

    bool hasElement(StringRef name) const
    {
        // todo consider collation
        return name_to_value_map.find(name) != name_to_value_map.end();
    }

    FieldType getValue(StringRef name) const
    {
        const auto it = name_to_value_map.find(name);
        if (it == std::end(name_to_value_map))
            throw Exception{
                "Unknown element '" + name.toString() + "' for type " + getName(),
                ErrorCodes::LOGICAL_ERROR};

        return it->getMapped();
    }

    Field castToName(const Field & value_or_name) const override;
    Field castToValue(const Field & value_or_name) const override;
    ColumnPtr convertToNameColumn(const IColumn & column) const override;

    void serializeBinary(const Field & field, WriteBuffer & ostr) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr) const override;
    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr) const override;
    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr) const override;
    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettingsJSON &)
        const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr) const override;

    void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const override;
    void deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint)
        const override;

    MutableColumnPtr createColumn() const override { return ColumnType::create(); }

    Field getDefault() const override;
    void insertDefaultInto(IColumn & column) const override;

    bool equals(const IDataType & rhs) const override;

    bool textCanContainOnlyValidUTF8() const override;
    size_t getSizeOfValueInMemory() const override { return sizeof(FieldType); }
};


using DataTypeEnum8 = DataTypeEnum<Int8>;
using DataTypeEnum16 = DataTypeEnum<Int16>;


} // namespace DB
