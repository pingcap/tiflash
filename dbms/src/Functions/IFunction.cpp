// Modified from: https://github.com/ClickHouse/ClickHouse/blob/30fcaeb2a3fff1bf894aae9c776bed7fd83f783f/dbms/src/Functions/IFunction.cpp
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

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/countBytesInFilter.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>

#include <ext/collection_cast.h>
#include <ext/range.h>


namespace DB
{
namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int ILLEGAL_COLUMN;
extern const int LOGICAL_ERROR;
} // namespace ErrorCodes

namespace
{
/** Return ColumnNullable of src, with null map as OR-ed null maps of args columns in blocks.
  * Or ColumnConst(ColumnNullable) if the result is always NULL or if the result is constant and always not NULL.
  */
ColumnPtr wrapInNullable(const ColumnPtr & src, Block & block, const ColumnNumbers & args, size_t result)
{
    ColumnPtr result_null_map_column;

    /// If result is already nullable.
    ColumnPtr src_not_nullable = src;

    if (src->onlyNull())
        return src;
    else if (src->isColumnNullable())
    {
        src_not_nullable = static_cast<const ColumnNullable &>(*src).getNestedColumnPtr();
        result_null_map_column = static_cast<const ColumnNullable &>(*src).getNullMapColumnPtr();
    }

    for (const auto & arg : args)
    {
        const ColumnWithTypeAndName & elem = block.getByPosition(arg);
        if (!elem.type->isNullable())
            continue;

        /// Const Nullable that are NULL.
        if (elem.column->onlyNull())
            return block.getByPosition(result).type->createColumnConst(block.rows(), Null());

        if (elem.column->isColumnConst())
            continue;

        if (elem.column->isColumnNullable())
        {
            const ColumnPtr & null_map_column = static_cast<const ColumnNullable &>(*elem.column).getNullMapColumnPtr();
            if (!result_null_map_column)
            {
                result_null_map_column = null_map_column;
            }
            else
            {
                MutableColumnPtr mutable_result_null_map_column = (*std::move(result_null_map_column)).mutate();

                NullMap & result_null_map = static_cast<ColumnUInt8 &>(*mutable_result_null_map_column).getData();
                const NullMap & src_null_map = static_cast<const ColumnUInt8 &>(*null_map_column).getData();

                for (size_t i = 0, size = result_null_map.size(); i < size; ++i)
                    if (src_null_map[i])
                        result_null_map[i] = 1;

                result_null_map_column = std::move(mutable_result_null_map_column);
            }
        }
    }

    if (!result_null_map_column)
        return makeNullable(src);

    if (src_not_nullable->isColumnConst())
        return ColumnNullable::create(src_not_nullable->convertToFullColumnIfConst(), result_null_map_column);
    else
        return ColumnNullable::create(src_not_nullable, result_null_map_column);
}

NullPresence getNullPresense(const ColumnsWithTypeAndName & args)
{
    NullPresence res;

    for (const auto & elem : args)
    {
        if (!res.has_nullable)
            res.has_nullable = elem.type->isNullable();
        if (!res.has_null_constant)
            res.has_null_constant = elem.type->onlyNull();
    }

    return res;
}

bool allArgumentsAreConstants(const Block & block, const ColumnNumbers & args)
{
    for (auto arg : args)
        if (!block.getByPosition(arg).column->isColumnConst())
            return false;

    return true;
}

/// Shared default of IFunctionBase::executeWithMask and IFunction::executeWithMask.
/// Functions that cannot throw are simply evaluated on all rows through
/// `entry` (the normal execution path) without counting the selected rows:
/// that is cheaper than copying the argument columns and the result for a
/// partial mask, and the masked-off rows then hold real values that the
/// consumer ignores. Functions that can throw count instead: an empty mask
/// skips evaluation entirely, and a partial mask keeps the filter/expand
/// treatment below so those rows are not evaluated at all.
template <typename ExecuteEntry>
void executeWithMaskDefault(
    const String & name,
    bool can_throw,
    Block & block,
    const ColumnNumbers & arguments,
    size_t result,
    const IColumn::Filter & mask,
    ExecuteEntry && entry)
{
    if (!can_throw)
    {
        entry(block, arguments, result);
        return;
    }

    auto & result_column = block.getByPosition(result);
    const size_t rows = mask.size();
    const size_t selected = countBytesInFilter(mask);

    if (selected == 0)
    {
        result_column.column = result_column.type->createColumnConstWithDefaultValue(rows);
        return;
    }

    if (selected == rows)
    {
        entry(block, arguments, result);
        return;
    }

    /// Partial mask of a throwing function: filter only the argument
    /// columns (the block may also carry unrelated columns with a different row
    /// count, e.g. join helper columns), execute on the filtered block, then
    /// expand the result back to full size.
    Block filtered_block;
    for (const auto pos : arguments)
    {
        const auto & argument = block.getByPosition(pos);
        filtered_block.insert({argument.column->filter(mask, selected), argument.type, argument.name});
    }
    filtered_block.insert({nullptr, result_column.type, ""});

    ColumnNumbers filtered_arguments(arguments.size());
    for (size_t i = 0; i < arguments.size(); ++i)
        filtered_arguments[i] = i;

    entry(filtered_block, filtered_arguments, arguments.size());

    ColumnPtr filtered_result = filtered_block.getByPosition(arguments.size()).column;
    if (auto materialized = filtered_result->convertToFullColumnIfConst())
        filtered_result = std::move(materialized);

    if (filtered_result->size() != selected)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Masked execution of function {} produced {} rows instead of {}",
            name,
            filtered_result->size(),
            selected);

    /// Expand the filtered result back: copy selected ranges from the filtered result
    /// and fill masked-off ranges with default values.
    auto expanded = filtered_result->cloneEmpty();
    expanded->reserve(rows);
    size_t source = 0;
    for (size_t begin = 0; begin < rows;)
    {
        size_t end = begin + 1;
        while (end < rows && (mask[end] != 0) == (mask[begin] != 0))
            ++end;
        if (mask[begin])
        {
            expanded->insertRangeFrom(*filtered_result, source, end - begin);
            source += end - begin;
        }
        else
            expanded->insertManyDefaults(end - begin);
        begin = end;
    }
    result_column.column = std::move(expanded);
}
} // namespace

void executeOnNonNullRows(
    const String & name,
    Block & block,
    const ColumnNumbers & arguments,
    size_t result,
    const IColumn::Filter & null_map,
    const std::function<void(Block &, const ColumnNumbers &, size_t)> & execute)
{
    IColumn::Filter mask(null_map.size());
    for (size_t i = 0; i < mask.size(); ++i)
        mask[i] = !null_map[i];
    executeWithMaskDefault(name, true, block, arguments, result, mask, execute);
    auto & column = block.getByPosition(result).column;
    if (auto materialized = column->convertToFullColumnIfConst())
        column = std::move(materialized);
}

NullPresence getNullPresense(const Block & block, const ColumnNumbers & args)
{
    NullPresence res;

    for (const auto & arg : args)
    {
        const auto & elem = block.getByPosition(arg);

        if (!res.has_nullable)
            res.has_nullable = elem.type->isNullable();
        if (!res.has_null_constant)
            res.has_null_constant = elem.type->onlyNull();
    }

    return res;
}

bool IExecutableFunction::defaultImplementationForConstantArguments(
    Block & block,
    const ColumnNumbers & args,
    size_t result) const
{
    ColumnNumbers arguments_to_remain_constants = getArgumentsThatAreAlwaysConstant();

    /// Check that these arguments are really constant.
    for (auto arg_num : arguments_to_remain_constants)
        if (arg_num < args.size() && !block.getByPosition(args[arg_num]).column->isColumnConst())
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Argument at index {} for function {}"
                " must be constant",
                arg_num,
                getName());

    if (args.empty() || !useDefaultImplementationForConstants() || !allArgumentsAreConstants(block, args))
        return false;

    Block temporary_block;
    bool have_converted_columns = false;

    size_t arguments_size = args.size();
    for (size_t arg_num = 0; arg_num < arguments_size; ++arg_num)
    {
        const ColumnWithTypeAndName & column = block.getByPosition(args[arg_num]);

        if (arguments_to_remain_constants.end()
            != std::find(arguments_to_remain_constants.begin(), arguments_to_remain_constants.end(), arg_num))
            temporary_block.insert(column);
        else
        {
            have_converted_columns = true;
            temporary_block.insert(
                {static_cast<const ColumnConst *>(column.column.get())->getDataColumnPtr(), column.type, column.name});
        }
    }

    /** When using default implementation for constants, the function requires at least one argument
      *  not in "arguments_to_remain_constants" set. Otherwise we get infinite recursion.
      */
    if (!have_converted_columns)
        throw Exception(
            "Number of arguments for function " + getName() + " doesn't match: the function requires more arguments",
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);

    temporary_block.insert(block.getByPosition(result));

    ColumnNumbers temporary_argument_numbers(arguments_size);
    for (size_t i = 0; i < arguments_size; ++i)
        temporary_argument_numbers[i] = i;

    execute(temporary_block, temporary_argument_numbers, arguments_size);

    block.getByPosition(result).column
        = ColumnConst::create(temporary_block.getByPosition(arguments_size).column, block.rows());
    return true;
}


bool IExecutableFunction::defaultImplementationForNulls(Block & block, const ColumnNumbers & args, size_t result) const
{
    if (args.empty() || !useDefaultImplementationForNulls())
        return false;

    NullPresence null_presence = getNullPresense(block, args);

    if (null_presence.has_null_constant)
    {
        block.getByPosition(result).column = block.getByPosition(result).type->createColumnConst(block.rows(), Null());
        return true;
    }

    if (null_presence.has_nullable)
    {
        Block temporary_block = createBlockWithNestedColumns(block, args, result);
        execute(temporary_block, args, result);
        block.getByPosition(result).column
            = wrapInNullable(temporary_block.getByPosition(result).column, block, args, result);
        return true;
    }

    return false;
}

void IExecutableFunction::execute(Block & block, const ColumnNumbers & args, size_t result) const
{
    if (defaultImplementationForConstantArguments(block, args, result))
        return;

    if (defaultImplementationForNulls(block, args, result))
        return;

    executeImpl(block, args, result);
}

void IFunctionBuilder::checkNumberOfArguments(size_t number_of_arguments) const
{
    if (isVariadic())
        return;

    size_t expected_number_of_arguments = getNumberOfArguments();

    if (number_of_arguments != expected_number_of_arguments)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Number of arguments for function {} doesn't match: passed {} , should be {}",
            getName(),
            number_of_arguments,
            expected_number_of_arguments);
}

FunctionBasePtr IFunctionBuilder::build(
    const ColumnsWithTypeAndName & arguments,
    const TiDB::TiDBCollatorPtr & collator) const
{
    return buildImpl(arguments, getReturnType(arguments), collator);
}

DataTypePtr IFunctionBuilder::getReturnType(const ColumnsWithTypeAndName & arguments) const
{
    checkNumberOfArguments(arguments.size());

    if (!arguments.empty() && useDefaultImplementationForNulls())
    {
        NullPresence null_presense = getNullPresense(arguments);

        if (null_presense.has_null_constant)
        {
            return makeNullable(std::make_shared<DataTypeNothing>());
        }
        if (null_presense.has_nullable)
        {
            Block nested_block = createBlockWithNestedColumns(
                Block(arguments),
                ext::collection_cast<ColumnNumbers>(ext::range(0, arguments.size())));
            auto return_type = getReturnTypeImpl(ColumnsWithTypeAndName(nested_block.begin(), nested_block.end()));
            return makeNullable(return_type);
        }
    }

    return getReturnTypeImpl(arguments);
}

void IFunctionBuilder::getLambdaArgumentTypes(DataTypes & arguments [[maybe_unused]]) const
{
    checkNumberOfArguments(arguments.size());
    return getLambdaArgumentTypesImpl(arguments);
}

void IFunctionBase::executeWithMask(
    Block & block,
    const ColumnNumbers & arguments,
    size_t result,
    const IColumn::Filter & mask) const
{
    executeWithMaskDefault(
        getName(),
        canThrow(),
        block,
        arguments,
        result,
        mask,
        [this](Block & b, const ColumnNumbers & a, size_t r) { execute(b, a, r); });
}

void IFunction::executeWithMask(
    Block & block,
    const ColumnNumbers & arguments,
    size_t result,
    const IColumn::Filter & mask) const
{
    /// Route execution through DefaultExecutable so that the null and constant
    /// default implementations apply, exactly like DefaultFunctionBase::execute
    /// does. The shared_ptr is non-owning: the executable is stack-local and
    /// never outlives this call.
    DefaultExecutable executable(std::shared_ptr<IFunction>(const_cast<IFunction *>(this), [](IFunction *) {}));
    executeWithMaskDefault(
        getName(),
        canThrow(),
        block,
        arguments,
        result,
        mask,
        [&executable](Block & b, const ColumnNumbers & a, size_t r) { executable.execute(b, a, r); });
}

} // namespace DB
