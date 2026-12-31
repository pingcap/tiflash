// Modified from: https://github.com/ClickHouse/ClickHouse/blob/30fcaeb2a3fff1bf894aae9c776bed7fd83f783f/dbms/src/Functions/FunctionsConditional.h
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

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NumberTraits.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/GatherUtils.h>
#include <Functions/IFunction.h>
#include <fmt/core.h>


namespace DB
{
using namespace GatherUtils;

/** Selection function by condition: if(cond, then, else).
  * cond - UInt8
  * then, else - numeric types for which there is a general type, or dates, datetimes, or strings, or arrays of these types.
  */


template <typename A, typename B, typename ResultType>
struct NumIfImpl
{
    static void vectorVector(
        const PaddedPODArray<UInt8> & cond,
        const PaddedPODArray<A> & a,
        const PaddedPODArray<B> & b,
        Block & block,
        size_t result)
    {
        size_t size = cond.size();
        auto col_res = ColumnVector<ResultType>::create();
        typename ColumnVector<ResultType>::Container & res = col_res->getData();
        res.resize(size);
        for (size_t i = 0; i < size; ++i)
            res[i] = cond[i] ? static_cast<ResultType>(a[i]) : static_cast<ResultType>(b[i]);
        block.getByPosition(result).column = std::move(col_res);
    }

    static void vectorConstant(
        const PaddedPODArray<UInt8> & cond,
        const PaddedPODArray<A> & a,
        B b,
        Block & block,
        size_t result)
    {
        size_t size = cond.size();
        auto col_res = ColumnVector<ResultType>::create();
        typename ColumnVector<ResultType>::Container & res = col_res->getData();
        res.resize(size);
        for (size_t i = 0; i < size; ++i)
            res[i] = cond[i] ? static_cast<ResultType>(a[i]) : static_cast<ResultType>(b);
        block.getByPosition(result).column = std::move(col_res);
    }

    static void constantVector(
        const PaddedPODArray<UInt8> & cond,
        A a,
        const PaddedPODArray<B> & b,
        Block & block,
        size_t result)
    {
        size_t size = cond.size();
        auto col_res = ColumnVector<ResultType>::create();
        typename ColumnVector<ResultType>::Container & res = col_res->getData();
        res.resize(size);
        for (size_t i = 0; i < size; ++i)
            res[i] = cond[i] ? static_cast<ResultType>(a) : static_cast<ResultType>(b[i]);
        block.getByPosition(result).column = std::move(col_res);
    }

    static void constantConstant(const PaddedPODArray<UInt8> & cond, A a, B b, Block & block, size_t result)
    {
        size_t size = cond.size();
        auto col_res = ColumnVector<ResultType>::create();
        typename ColumnVector<ResultType>::Container & res = col_res->getData();
        res.resize(size);
        for (size_t i = 0; i < size; ++i)
            res[i] = cond[i] ? static_cast<ResultType>(a) : static_cast<ResultType>(b);
        block.getByPosition(result).column = std::move(col_res);
    }
};

template <typename A, typename B>
struct NumIfImpl<A, B, NumberTraits::Error>
{
private:
    static void throwError()
    {
        throw Exception(
            "Internal logic error: invalid types of arguments 2 and 3 of if",
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
    }

public:
    template <typename... Args>
    static void vectorVector(Args &&...)
    {
        throwError();
    }
    template <typename... Args>
    static void vectorConstant(Args &&...)
    {
        throwError();
    }
    template <typename... Args>
    static void constantVector(Args &&...)
    {
        throwError();
    }
    template <typename... Args>
    static void constantConstant(Args &&...)
    {
        throwError();
    }
};


class FunctionIf : public IFunction
{
public:
    static constexpr auto name = "if";
    static FunctionPtr create(const Context &) { return std::make_shared<FunctionIf>(); }

private:
    template <typename T0, typename T1>
    bool executeRightType(
        const ColumnUInt8 * cond_col,
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        const ColumnVector<T0> * col_left) const
    {
        const ColumnVector<T1> * col_right_vec
            = checkAndGetColumn<ColumnVector<T1>>(block.getByPosition(arguments[2]).column.get());
        const ColumnConst * col_right_const
            = checkAndGetColumnConst<ColumnVector<T1>>(block.getByPosition(arguments[2]).column.get());

        if (!col_right_vec && !col_right_const)
            return false;

        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if (col_right_vec)
            NumIfImpl<T0, T1, ResultType>::vectorVector(
                cond_col->getData(),
                col_left->getData(),
                col_right_vec->getData(),
                block,
                result);
        else
            NumIfImpl<T0, T1, ResultType>::vectorConstant(
                cond_col->getData(),
                col_left->getData(),
                col_right_const->template getValue<T1>(),
                block,
                result);

        return true;
    }

    template <typename T0, typename T1>
    bool executeConstRightType(
        const ColumnUInt8 * cond_col,
        Block & block,
        const ColumnNumbers & arguments,
        size_t result,
        const ColumnConst * col_left) const
    {
        const ColumnVector<T1> * col_right_vec
            = checkAndGetColumn<ColumnVector<T1>>(block.getByPosition(arguments[2]).column.get());
        const ColumnConst * col_right_const
            = checkAndGetColumnConst<ColumnVector<T1>>(block.getByPosition(arguments[2]).column.get());

        if (!col_right_vec && !col_right_const)
            return false;

        using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

        if (col_right_vec)
            NumIfImpl<T0, T1, ResultType>::constantVector(
                cond_col->getData(),
                col_left->template getValue<T0>(),
                col_right_vec->getData(),
                block,
                result);
        else
            NumIfImpl<T0, T1, ResultType>::constantConstant(
                cond_col->getData(),
                col_left->template getValue<T0>(),
                col_right_const->template getValue<T1>(),
                block,
                result);

        return true;
    }

    template <typename T0, typename T1>
    bool executeRightTypeArray(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] Block & block,
        [[maybe_unused]] const ColumnNumbers & arguments,
        [[maybe_unused]] size_t result,
        [[maybe_unused]] const ColumnArray * col_left_array) const
    {
        if constexpr (std::is_same_v<NumberTraits::Error, typename NumberTraits::ResultOfIf<T0, T1>::Type>)
            return false;
        else
        {
            const IColumn * col_right_untyped = block.getByPosition(arguments[2]).column.get();

            const ColumnArray * col_right_array = checkAndGetColumn<ColumnArray>(col_right_untyped);
            const ColumnConst * col_right_const_array = checkAndGetColumnConst<ColumnArray>(col_right_untyped);

            if (!col_right_array && !col_right_const_array)
                return false;

            using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

            if (col_right_array)
            {
                const ColumnVector<T1> * col_right_vec
                    = checkAndGetColumn<ColumnVector<T1>>(&col_right_array->getData());

                if (!col_right_vec)
                    return false;

                auto res = block.getByPosition(result).type->createColumn();

                conditional(
                    NumericArraySource<T0>(*col_left_array),
                    NumericArraySource<T1>(*col_right_array),
                    NumericArraySink<ResultType>(static_cast<ColumnArray &>(*res), block.rows()),
                    cond_col->getData());

                block.getByPosition(result).column = std::move(res);
            }
            else
            {
                const ColumnArray * col_right_const_array_data
                    = checkAndGetColumn<ColumnArray>(&col_right_const_array->getDataColumn());
                if (!checkColumn<ColumnVector<T1>>(&col_right_const_array_data->getData()))
                    return false;

                auto res = block.getByPosition(result).type->createColumn();

                conditional(
                    NumericArraySource<T0>(*col_left_array),
                    ConstSource<NumericArraySource<T1>>(*col_right_const_array),
                    NumericArraySink<ResultType>(static_cast<ColumnArray &>(*res), block.rows()),
                    cond_col->getData());

                block.getByPosition(result).column = std::move(res);
            }

            return true;
        }
    }

    template <typename T0, typename T1>
    bool executeConstRightTypeArray(
        [[maybe_unused]] const ColumnUInt8 * cond_col,
        [[maybe_unused]] Block & block,
        [[maybe_unused]] const ColumnNumbers & arguments,
        [[maybe_unused]] size_t result,
        [[maybe_unused]] const ColumnConst * col_left_const_array) const
    {
        if constexpr (std::is_same_v<NumberTraits::Error, typename NumberTraits::ResultOfIf<T0, T1>::Type>)
            return false;
        else
        {
            const IColumn * col_right_untyped = block.getByPosition(arguments[2]).column.get();

            const ColumnArray * col_right_array = checkAndGetColumn<ColumnArray>(col_right_untyped);
            const ColumnConst * col_right_const_array = checkAndGetColumnConst<ColumnArray>(col_right_untyped);

            if (!col_right_array && !col_right_const_array)
                return false;

            using ResultType = typename NumberTraits::ResultOfIf<T0, T1>::Type;

            if (col_right_array)
            {
                const ColumnVector<T1> * col_right_vec
                    = checkAndGetColumn<ColumnVector<T1>>(&col_right_array->getData());

                if (!col_right_vec)
                    return false;

                auto res = block.getByPosition(result).type->createColumn();

                conditional(
                    ConstSource<NumericArraySource<T0>>(*col_left_const_array),
                    NumericArraySource<T1>(*col_right_array),
                    NumericArraySink<ResultType>(static_cast<ColumnArray &>(*res), block.rows()),
                    cond_col->getData());

                block.getByPosition(result).column = std::move(res);
            }
            else
            {
                const ColumnArray * col_right_const_array_data
                    = checkAndGetColumn<ColumnArray>(&col_right_const_array->getDataColumn());
                if (!checkColumn<ColumnVector<T1>>(&col_right_const_array_data->getData()))
                    return false;

                auto res = block.getByPosition(result).type->createColumn();

                conditional(
                    ConstSource<NumericArraySource<T0>>(*col_left_const_array),
                    ConstSource<NumericArraySource<T1>>(*col_right_const_array),
                    NumericArraySink<ResultType>(static_cast<ColumnArray &>(*res), block.rows()),
                    cond_col->getData());

                block.getByPosition(result).column = std::move(res);
            }

            return true;
        }
    }

    template <typename T0>
    bool executeLeftType(const ColumnUInt8 * cond_col, Block & block, const ColumnNumbers & arguments, size_t result)
        const
    {
        const IColumn * col_left_untyped = block.getByPosition(arguments[1]).column.get();

        const ColumnVector<T0> * col_left = nullptr;
        const ColumnConst * col_const_left = nullptr;
        const ColumnArray * col_arr_left = nullptr;
        const ColumnVector<T0> * col_arr_left_elems = nullptr;
        const ColumnConst * col_const_arr_left = nullptr;

        col_left = checkAndGetColumn<ColumnVector<T0>>(col_left_untyped);
        if (!col_left)
        {
            col_const_left = checkAndGetColumnConst<ColumnVector<T0>>(col_left_untyped);
            if (!col_const_left)
            {
                col_arr_left = checkAndGetColumn<ColumnArray>(col_left_untyped);

                if (col_arr_left)
                    col_arr_left_elems = checkAndGetColumn<ColumnVector<T0>>(&col_arr_left->getData());
                else
                    col_const_arr_left = checkAndGetColumnConst<ColumnArray>(col_left_untyped);
            }
        }

        if (col_left)
        {
            if (executeRightType<T0, UInt8>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, UInt16>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, UInt32>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, UInt64>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Int8>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Int16>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Int32>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Int64>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Float32>(cond_col, block, arguments, result, col_left)
                || executeRightType<T0, Float64>(cond_col, block, arguments, result, col_left))
                return true;
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of third argument of function {}",
                        block.getByPosition(arguments[2]).column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
        }
        else if (col_const_left)
        {
            if (executeConstRightType<T0, UInt8>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, UInt16>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, UInt32>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, UInt64>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Int8>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Int16>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Int32>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Int64>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Float32>(cond_col, block, arguments, result, col_const_left)
                || executeConstRightType<T0, Float64>(cond_col, block, arguments, result, col_const_left))
                return true;
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of third argument of function {}",
                        block.getByPosition(arguments[2]).column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
        }
        else if (col_arr_left && col_arr_left_elems)
        {
            if (executeRightTypeArray<T0, UInt8>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, UInt16>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, UInt32>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, UInt64>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Int8>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Int16>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Int32>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Int64>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Float32>(cond_col, block, arguments, result, col_arr_left)
                || executeRightTypeArray<T0, Float64>(cond_col, block, arguments, result, col_arr_left))
                return true;
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of third argument of function {}",
                        block.getByPosition(arguments[2]).column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
        }
        else if (
            col_const_arr_left
            && checkColumn<ColumnVector<T0>>(
                &static_cast<const ColumnArray &>(col_const_arr_left->getDataColumn()).getData()))
        {
            if (executeConstRightTypeArray<T0, UInt8>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, UInt16>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, UInt32>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, UInt64>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Int8>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Int16>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Int32>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Int64>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Float32>(cond_col, block, arguments, result, col_const_arr_left)
                || executeConstRightTypeArray<T0, Float64>(cond_col, block, arguments, result, col_const_arr_left))
                return true;
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of third argument of function {}",
                        block.getByPosition(arguments[2]).column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
        }

        return false;
    }

    static bool executeString(
        const ColumnUInt8 * cond_col,
        Block & block,
        const ColumnNumbers & arguments,
        size_t result)
    {
        const IColumn * col_then_untyped = block.getByPosition(arguments[1]).column.get();
        const IColumn * col_else_untyped = block.getByPosition(arguments[2]).column.get();

        const ColumnString * col_then = checkAndGetColumn<ColumnString>(col_then_untyped);
        const ColumnString * col_else = checkAndGetColumn<ColumnString>(col_else_untyped);
        const ColumnFixedString * col_then_fixed = checkAndGetColumn<ColumnFixedString>(col_then_untyped);
        const ColumnFixedString * col_else_fixed = checkAndGetColumn<ColumnFixedString>(col_else_untyped);
        const ColumnConst * col_then_const = checkAndGetColumnConst<ColumnString>(col_then_untyped);
        const ColumnConst * col_else_const = checkAndGetColumnConst<ColumnString>(col_else_untyped);
        const ColumnConst * col_then_const_fixed = checkAndGetColumnConst<ColumnFixedString>(col_then_untyped);
        const ColumnConst * col_else_const_fixed = checkAndGetColumnConst<ColumnFixedString>(col_else_untyped);

        const PaddedPODArray<UInt8> & cond_data = cond_col->getData();
        size_t rows = cond_data.size();

        if ((col_then_fixed || col_then_const_fixed) && (col_else_fixed || col_else_const_fixed))
        {
            /// The result is FixedString.

            auto col_res_untyped = block.getByPosition(result).type->createColumn();
            ColumnFixedString * col_res = static_cast<ColumnFixedString *>(col_res_untyped.get());
            auto sink = FixedStringSink(*col_res, rows);

            if (col_then_fixed && col_else_fixed)
                conditional(FixedStringSource(*col_then_fixed), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else_const_fixed)
                conditional(
                    FixedStringSource(*col_then_fixed),
                    ConstSource<FixedStringSource>(*col_else_const_fixed),
                    sink,
                    cond_data);
            else if (col_then_const_fixed && col_else_fixed)
                conditional(
                    ConstSource<FixedStringSource>(*col_then_const_fixed),
                    FixedStringSource(*col_else_fixed),
                    sink,
                    cond_data);
            else if (col_then_const_fixed && col_else_const_fixed)
                conditional(
                    ConstSource<FixedStringSource>(*col_then_const_fixed),
                    ConstSource<FixedStringSource>(*col_else_const_fixed),
                    sink,
                    cond_data);

            block.getByPosition(result).column = std::move(col_res_untyped);
            return true;
        }

        if ((col_then || col_then_const || col_then_fixed || col_then_const_fixed)
            && (col_else || col_else_const || col_else_fixed || col_else_const_fixed))
        {
            /// The result is String.
            auto col_res = ColumnString::create();
            auto sink = StringSink(*col_res, rows);

            if (col_then && col_else)
                conditional(StringSource(*col_then), StringSource(*col_else), sink, cond_data);
            else if (col_then && col_else_const)
                conditional(StringSource(*col_then), ConstSource<StringSource>(*col_else_const), sink, cond_data);
            else if (col_then_const && col_else)
                conditional(ConstSource<StringSource>(*col_then_const), StringSource(*col_else), sink, cond_data);
            else if (col_then_const && col_else_const)
                conditional(
                    ConstSource<StringSource>(*col_then_const),
                    ConstSource<StringSource>(*col_else_const),
                    sink,
                    cond_data);
            else if (col_then && col_else_fixed)
                conditional(StringSource(*col_then), FixedStringSource(*col_else_fixed), sink, cond_data);
            else if (col_then_fixed && col_else)
                conditional(FixedStringSource(*col_then_fixed), StringSource(*col_else), sink, cond_data);
            else if (col_then_const && col_else_fixed)
                conditional(
                    ConstSource<StringSource>(*col_then_const),
                    FixedStringSource(*col_else_fixed),
                    sink,
                    cond_data);
            else if (col_then_fixed && col_else_const)
                conditional(
                    FixedStringSource(*col_then_fixed),
                    ConstSource<StringSource>(*col_else_const),
                    sink,
                    cond_data);
            else if (col_then && col_else_const_fixed)
                conditional(
                    StringSource(*col_then),
                    ConstSource<FixedStringSource>(*col_else_const_fixed),
                    sink,
                    cond_data);
            else if (col_then_const_fixed && col_else)
                conditional(
                    ConstSource<FixedStringSource>(*col_then_const_fixed),
                    StringSource(*col_else),
                    sink,
                    cond_data);
            else if (col_then_const && col_else_const_fixed)
                conditional(
                    ConstSource<StringSource>(*col_then_const),
                    ConstSource<FixedStringSource>(*col_else_const_fixed),
                    sink,
                    cond_data);
            else if (col_then_const_fixed && col_else_const)
                conditional(
                    ConstSource<FixedStringSource>(*col_then_const_fixed),
                    ConstSource<StringSource>(*col_else_const),
                    sink,
                    cond_data);

            block.getByPosition(result).column = std::move(col_res);
            return true;
        }

        return false;
    }

    static bool executeGenericArray(
        const ColumnUInt8 * cond_col,
        Block & block,
        const ColumnNumbers & arguments,
        size_t result)
    {
        /// For generic implementation, arrays must be of same type.
        if (!block.getByPosition(arguments[1]).type->equals(*block.getByPosition(arguments[2]).type))
            return false;

        const IColumn * col_then_untyped = block.getByPosition(arguments[1]).column.get();
        const IColumn * col_else_untyped = block.getByPosition(arguments[2]).column.get();

        const ColumnArray * col_arr_then = checkAndGetColumn<ColumnArray>(col_then_untyped);
        const ColumnArray * col_arr_else = checkAndGetColumn<ColumnArray>(col_else_untyped);
        const ColumnConst * col_arr_then_const = checkAndGetColumnConst<ColumnArray>(col_then_untyped);
        const ColumnConst * col_arr_else_const = checkAndGetColumnConst<ColumnArray>(col_else_untyped);

        const PaddedPODArray<UInt8> & cond_data = cond_col->getData();
        size_t rows = cond_data.size();

        if ((col_arr_then || col_arr_then_const) && (col_arr_else || col_arr_else_const))
        {
            auto res = block.getByPosition(result).type->createColumn();
            auto * col_res = static_cast<ColumnArray *>(res.get());

            if (col_arr_then && col_arr_else)
                conditional(
                    GenericArraySource(*col_arr_then),
                    GenericArraySource(*col_arr_else),
                    GenericArraySink(*col_res, rows),
                    cond_data);
            else if (col_arr_then && col_arr_else_const)
                conditional(
                    GenericArraySource(*col_arr_then),
                    ConstSource<GenericArraySource>(*col_arr_else_const),
                    GenericArraySink(*col_res, rows),
                    cond_data);
            else if (col_arr_then_const && col_arr_else)
                conditional(
                    ConstSource<GenericArraySource>(*col_arr_then_const),
                    GenericArraySource(*col_arr_else),
                    GenericArraySink(*col_res, rows),
                    cond_data);
            else if (col_arr_then_const && col_arr_else_const)
                conditional(
                    ConstSource<GenericArraySource>(*col_arr_then_const),
                    ConstSource<GenericArraySource>(*col_arr_else_const),
                    GenericArraySink(*col_res, rows),
                    cond_data);
            else
                return false;

            block.getByPosition(result).column = std::move(res);
            return true;
        }

        return false;
    }

    bool executeTuple(Block & block, const ColumnNumbers & arguments, size_t result) const
    {
        /// Calculate function for each corresponding elements of tuples.

        const ColumnWithTypeAndName & arg1 = block.getByPosition(arguments[1]);
        const ColumnWithTypeAndName & arg2 = block.getByPosition(arguments[2]);

        Columns col1_contents;
        Columns col2_contents;

        if (const ColumnTuple * tuple1 = typeid_cast<const ColumnTuple *>(arg1.column.get()))
            col1_contents = tuple1->getColumns();
        else if (const ColumnConst * const_tuple = checkAndGetColumnConst<ColumnTuple>(arg1.column.get()))
            col1_contents = convertConstTupleToConstantElements(*const_tuple);
        else
            return false;

        if (const ColumnTuple * tuple2 = typeid_cast<const ColumnTuple *>(arg2.column.get()))
            col2_contents = tuple2->getColumns();
        else if (const ColumnConst * const_tuple = checkAndGetColumnConst<ColumnTuple>(arg2.column.get()))
            col2_contents = convertConstTupleToConstantElements(*const_tuple);
        else
            return false;

        const DataTypeTuple & type1 = static_cast<const DataTypeTuple &>(*arg1.type);
        const DataTypeTuple & type2 = static_cast<const DataTypeTuple &>(*arg2.type);

        Block temporary_block;
        temporary_block.insert(block.getByPosition(arguments[0]));

        size_t tuple_size = type1.getElements().size();
        Columns tuple_columns(tuple_size);

        for (size_t i = 0; i < tuple_size; ++i)
        {
            temporary_block.insert(
                {nullptr,
                 getReturnTypeImpl({std::make_shared<DataTypeUInt8>(), type1.getElements()[i], type2.getElements()[i]}),
                 {}});

            temporary_block.insert({col1_contents[i], type1.getElements()[i], {}});
            temporary_block.insert({col2_contents[i], type2.getElements()[i], {}});

            /// temporary_block will be: cond, res_0, ..., res_i, then_i, else_i
            executeImpl(temporary_block, {0, i + 2, i + 3}, i + 1);
            temporary_block.erase(i + 3);
            temporary_block.erase(i + 2);

            tuple_columns[i] = temporary_block.getByPosition(i + 1).column;
        }

        /// temporary_block is: cond, res_0, res_1, res_2...

        block.getByPosition(result).column = ColumnTuple::create(tuple_columns);
        return true;
    }

    bool executeForNullableCondition(Block & block, const ColumnNumbers & arguments, size_t result) const
    {
        const ColumnWithTypeAndName & arg_cond = block.getByPosition(arguments[0]);
        bool cond_is_null = arg_cond.column->onlyNull();
        bool cond_is_nullable = arg_cond.column->isColumnNullable();

        if (cond_is_null)
        {
            block.getByPosition(result).column
                = block.getByPosition(result).type->createColumnConstWithDefaultValue(block.rows());
            return true;
        }

        if (cond_is_nullable)
        {
            Block temporary_block{
                {static_cast<const ColumnNullable &>(*arg_cond.column).getNestedColumnPtr(),
                 removeNullable(arg_cond.type),
                 arg_cond.name},
                block.getByPosition(arguments[1]),
                block.getByPosition(arguments[2]),
                block.getByPosition(result)};

            executeImpl(temporary_block, {0, 1, 2}, 3);

            const ColumnPtr & result_column = temporary_block.getByPosition(3).column;
            if (result_column->isColumnNullable())
            {
                MutableColumnPtr mutable_result_column = (*std::move(result_column)).mutate();
                static_cast<ColumnNullable &>(*mutable_result_column)
                    .applyNullMap(static_cast<const ColumnNullable &>(*arg_cond.column));
                block.getByPosition(result).column = std::move(mutable_result_column);
                return true;
            }
            else if (result_column->onlyNull())
            {
                block.getByPosition(result).column
                    = block.getByPosition(result).type->createColumnConstWithDefaultValue(block.rows());
                return true;
            }
            else
            {
                block.getByPosition(result).column = ColumnNullable::create(
                    materializeColumnIfConst(result_column),
                    static_cast<const ColumnNullable &>(*arg_cond.column).getNullMapColumnPtr());
                return true;
            }
        }

        return false;
    }

    static ColumnPtr materializeColumnIfConst(const ColumnPtr & column)
    {
        if (ColumnPtr res = column->convertToFullColumnIfConst())
            return res;
        return column;
    }

    static ColumnPtr makeNullableColumnIfNot(const ColumnPtr & column)
    {
        if (column->isColumnNullable())
            return column;

        return ColumnNullable::create(materializeColumnIfConst(column), ColumnUInt8::create(column->size(), 0));
    }

    static ColumnPtr getNestedColumn(const ColumnPtr & column)
    {
        if (column->isColumnNullable())
            return static_cast<const ColumnNullable &>(*column).getNestedColumnPtr();

        return column;
    }

    bool executeForNullableThenElse(Block & block, const ColumnNumbers & arguments, size_t result) const
    {
        const ColumnWithTypeAndName & arg_cond = block.getByPosition(arguments[0]);
        const ColumnWithTypeAndName & arg_then = block.getByPosition(arguments[1]);
        const ColumnWithTypeAndName & arg_else = block.getByPosition(arguments[2]);

        bool then_is_nullable = typeid_cast<const ColumnNullable *>(arg_then.column.get());
        bool else_is_nullable = typeid_cast<const ColumnNullable *>(arg_else.column.get());

        if (!then_is_nullable && !else_is_nullable)
            return false;

        /** Calculate null mask of result and nested column separately.
          */
        ColumnPtr result_null_mask;

        {
            Block temporary_block(
                {arg_cond,
                 {then_is_nullable ? static_cast<const ColumnNullable *>(arg_then.column.get())->getNullMapColumnPtr()
                                   : DataTypeUInt8().createColumnConstWithDefaultValue(block.rows()),
                  std::make_shared<DataTypeUInt8>(),
                  ""},
                 {else_is_nullable ? static_cast<const ColumnNullable *>(arg_else.column.get())->getNullMapColumnPtr()
                                   : DataTypeUInt8().createColumnConstWithDefaultValue(block.rows()),
                  std::make_shared<DataTypeUInt8>(),
                  ""},
                 {nullptr, std::make_shared<DataTypeUInt8>(), ""}});

            executeImpl(temporary_block, {0, 1, 2}, 3);

            result_null_mask = temporary_block.getByPosition(3).column;
        }

        ColumnPtr result_nested_column;

        {
            Block temporary_block(
                {arg_cond,
                 {getNestedColumn(arg_then.column), removeNullable(arg_then.type), ""},
                 {getNestedColumn(arg_else.column), removeNullable(arg_else.type), ""},
                 {nullptr, removeNullable(block.getByPosition(result).type), ""}});

            executeImpl(temporary_block, {0, 1, 2}, 3);

            result_nested_column = temporary_block.getByPosition(3).column;
        }

        block.getByPosition(result).column = ColumnNullable::create(
            materializeColumnIfConst(result_nested_column),
            materializeColumnIfConst(result_null_mask));
        return true;
    }

    bool executeForNullThenElse(Block & block, const ColumnNumbers & arguments, size_t result) const
    {
        const ColumnWithTypeAndName & arg_cond = block.getByPosition(arguments[0]);
        const ColumnWithTypeAndName & arg_then = block.getByPosition(arguments[1]);
        const ColumnWithTypeAndName & arg_else = block.getByPosition(arguments[2]);

        bool then_is_null = arg_then.column->onlyNull();
        bool else_is_null = arg_else.column->onlyNull();

        if (!then_is_null && !else_is_null)
            return false;

        if (then_is_null && else_is_null)
        {
            block.getByPosition(result).column
                = block.getByPosition(result).type->createColumnConstWithDefaultValue(block.rows());
            return true;
        }

        const ColumnUInt8 * cond_col = typeid_cast<const ColumnUInt8 *>(arg_cond.column.get());
        const ColumnConst * cond_const_col = checkAndGetColumnConst<ColumnVector<UInt8>>(arg_cond.column.get());

        /// If then is NULL, we create Nullable column with null mask OR-ed with condition.
        if (then_is_null)
        {
            if (cond_col)
            {
                if (arg_else.column->isColumnNullable())
                {
                    auto arg_else_column = arg_else.column;
                    auto result_column = (*std::move(arg_else_column)).mutate();
                    static_cast<ColumnNullable &>(*result_column)
                        .applyNullMap(static_cast<const ColumnUInt8 &>(*arg_cond.column));
                    block.getByPosition(result).column = std::move(result_column);
                }
                else
                {
                    block.getByPosition(result).column
                        = ColumnNullable::create(materializeColumnIfConst(arg_else.column), arg_cond.column);
                }
            }
            else if (cond_const_col)
            {
                if (cond_const_col->getValue<UInt8>())
                    block.getByPosition(result).column
                        = block.getByPosition(result).type->createColumn()->cloneResized(block.rows());
                else
                    block.getByPosition(result).column = makeNullableColumnIfNot(arg_else.column);
            }
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of first argument of function {}. Must be ColumnUInt8 or ColumnConstUInt8.",
                        arg_cond.column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
            return true;
        }

        /// If else is NULL, we create Nullable column with null mask OR-ed with negated condition.
        if (else_is_null)
        {
            if (cond_col)
            {
                size_t size = block.rows();
                const auto & null_map_data = cond_col->getData();

                auto negated_null_map = ColumnUInt8::create();
                auto & negated_null_map_data = negated_null_map->getData();
                negated_null_map_data.resize(size);

                for (size_t i = 0; i < size; ++i)
                    negated_null_map_data[i] = !null_map_data[i];

                if (arg_then.column->isColumnNullable())
                {
                    auto arg_then_column = arg_then.column;
                    auto result_column = (*std::move(arg_then_column)).mutate();
                    static_cast<ColumnNullable &>(*result_column)
                        .applyNegatedNullMap(static_cast<const ColumnUInt8 &>(*arg_cond.column));
                    block.getByPosition(result).column = std::move(result_column);
                }
                else
                {
                    block.getByPosition(result).column = ColumnNullable::create(
                        materializeColumnIfConst(arg_then.column),
                        std::move(negated_null_map));
                }
            }
            else if (cond_const_col)
            {
                if (cond_const_col->getValue<UInt8>())
                    block.getByPosition(result).column = makeNullableColumnIfNot(arg_then.column);
                else
                    block.getByPosition(result).column
                        = block.getByPosition(result).type->createColumn()->cloneResized(block.rows());
            }
            else
                throw Exception(
                    fmt::format(
                        "Illegal column {} of first argument of function {}. Must be ColumnUInt8 or ColumnConstUInt8.",
                        arg_cond.column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
            return true;
        }

        return false;
    }

    static bool typeContainsEnum(const DataTypePtr & type)
    {
        const auto nested = removeNullable(type);
        if (nested->isEnum())
            return true;
        if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested.get()))
            return typeContainsEnum(array_type->getNestedType());
        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested.get()))
        {
            for (const auto & element : tuple_type->getElements())
            {
                if (typeContainsEnum(element))
                    return true;
            }
        }
        return false;
    }

    /// Convert an enum branch (including enum elements nested in arrays and tuples) to the
    /// element-name column expected by the inferred result type. Returns the original column
    /// and type when no conversion is needed.
    static std::pair<ColumnPtr, DataTypePtr> convertEnumBranchToResultType(
        const ColumnPtr & column,
        const DataTypePtr & type,
        const DataTypePtr & result_type)
    {
        if (type->equals(*result_type))
        {
            /// A constant nullable column already matches the inferred nullable result type,
            /// but downstream nullable handlers don't recognize ColumnConst(ColumnNullable),
            /// so materialize it before dispatch.
            if (const auto * const_column = typeid_cast<const ColumnConst *>(column.get());
                const_column != nullptr && const_column->getDataColumn().isColumnNullable())
                return {const_column->convertToFullColumnIfConst(), type};
            return {column, type};
        }

        /// Promote a non-nullable branch to the nullable result type so that both branches
        /// have compatible types, e.g. String and Nullable(String) elements inside arrays.
        if (!type->isNullable() && result_type->isNullable())
        {
            auto [converted, converted_type] = convertEnumBranchToResultType(column, type, removeNullable(result_type));
            ColumnPtr materialized = converted->convertToFullColumnIfConst();
            if (!materialized)
                materialized = converted;
            ColumnPtr null_map = ColumnUInt8::create(materialized->size(), 0);
            return {ColumnNullable::create(materialized, null_map), makeNullable(std::move(converted_type))};
        }

        if (const auto * const_column = typeid_cast<const ColumnConst *>(column.get()))
        {
            auto [converted, converted_type]
                = convertEnumBranchToResultType(const_column->getDataColumnPtr(), type, result_type);
            if (converted.get() == const_column->getDataColumnPtr().get())
                return {column, type};
            ColumnPtr converted_const = ColumnConst::create(converted, const_column->size());
            /// Downstream nullable handlers don't recognize ColumnConst(ColumnNullable),
            /// so materialize converted nullable constants.
            if (converted_type->isNullable())
                return {converted_const->convertToFullColumnIfConst(), converted_type};
            return {converted_const, converted_type};
        }

        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
        {
            const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
            if (!nullable_column)
                return {column, type};

            auto [converted, converted_type] = convertEnumBranchToResultType(
                nullable_column->getNestedColumnPtr(),
                nullable_type->getNestedType(),
                removeNullable(result_type));
            if (converted.get() == nullable_column->getNestedColumnPtr().get())
                return {column, type};
            DataTypePtr converted_nullable_type
                = result_type->isNullable() ? makeNullable(converted_type) : converted_type;
            return {
                ColumnNullable::create(converted, nullable_column->getNullMapColumnPtr()),
                std::move(converted_nullable_type)};
        }

        if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
        {
            const auto * result_array_type = typeid_cast<const DataTypeArray *>(removeNullable(result_type).get());
            const auto * array_column = typeid_cast<const ColumnArray *>(column.get());
            if (!result_array_type || !array_column)
                return {column, type};

            auto [converted, converted_type] = convertEnumBranchToResultType(
                array_column->getDataPtr(),
                array_type->getNestedType(),
                result_array_type->getNestedType());
            if (converted.get() == array_column->getDataPtr().get())
                return {column, type};
            return {
                ColumnArray::create(converted, array_column->getOffsetsPtr()),
                std::make_shared<DataTypeArray>(converted_type)};
        }

        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
        {
            const auto * result_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(result_type).get());
            const auto * tuple_column = typeid_cast<const ColumnTuple *>(column.get());
            if (!result_tuple_type || !tuple_column)
                return {column, type};

            const auto & elements = tuple_type->getElements();
            const auto & result_elements = result_tuple_type->getElements();
            if (elements.size() != result_elements.size())
                return {column, type};

            bool changed = false;
            Columns converted_columns;
            DataTypes converted_elements;
            converted_columns.reserve(elements.size());
            converted_elements.reserve(elements.size());
            for (size_t i = 0; i < elements.size(); ++i)
            {
                auto [converted, converted_type]
                    = convertEnumBranchToResultType(tuple_column->getColumns()[i], elements[i], result_elements[i]);
                changed = changed || converted.get() != tuple_column->getColumns()[i].get();
                converted_columns.push_back(std::move(converted));
                converted_elements.push_back(std::move(converted_type));
            }
            if (!changed)
                return {column, type};
            return {ColumnTuple::create(converted_columns), std::make_shared<DataTypeTuple>(converted_elements)};
        }

        if (typeid_cast<const DataTypeFixedString *>(type.get()) != nullptr
            && removeNullable(result_type)->isStringOrFixedString())
        {
            auto res = ColumnString::create();
            for (size_t i = 0; i < column->size(); ++i)
            {
                const auto value = column->getDataAt(i);
                res->insertData(value.data, value.size);
            }
            return {std::move(res), std::make_shared<DataTypeString>()};
        }

        if (const auto * enum_type = dynamic_cast<const IDataTypeEnum *>(type.get());
            enum_type != nullptr && removeNullable(result_type)->isStringOrFixedString())
            return {enum_type->convertToNameColumn(*column), std::make_shared<DataTypeString>()};

        return {column, type};
    }

    bool executeWithConvertedEnumBranches(Block & block, const ColumnNumbers & arguments, size_t result) const
    {
        const auto & result_type = block.getByPosition(result).type;
        const auto result_nested = removeNullable(result_type);
        if (result_nested->isEnum())
            return false;
        const bool result_is_string = result_nested->isStringOrFixedString();
        const bool result_is_array = typeid_cast<const DataTypeArray *>(result_nested.get()) != nullptr;
        const bool result_is_tuple = typeid_cast<const DataTypeTuple *>(result_nested.get()) != nullptr;
        if (!result_is_string && !result_is_array && !result_is_tuple)
            return false;

        const auto & arg_then = block.getByPosition(arguments[1]);
        const auto & arg_else = block.getByPosition(arguments[2]);
        if (!typeContainsEnum(arg_then.type) && !typeContainsEnum(arg_else.type))
            return false;

        auto convert_enum_branch = [&](const ColumnWithTypeAndName & arg) -> ColumnWithTypeAndName {
            auto [column, type] = convertEnumBranchToResultType(arg.column, arg.type, result_type);
            if (column.get() == arg.column.get())
                return arg;
            return {std::move(column), std::move(type), arg.name};
        };

        auto then_column = convert_enum_branch(arg_then);
        auto else_column = convert_enum_branch(arg_else);
        if (then_column.column.get() == arg_then.column.get() && else_column.column.get() == arg_else.column.get())
            return false;

        Block temporary_block{
            block.getByPosition(arguments[0]),
            std::move(then_column),
            std::move(else_column),
            {nullptr, result_type, ""}};
        executeImpl(temporary_block, {0, 1, 2}, 3);
        block.getByPosition(result).column = temporary_block.getByPosition(3).column;
        return true;
    }

public:
    String getName() const override { return name; }

    size_t getNumberOfArguments() const override { return 3; }

    bool useDefaultImplementationForNulls() const override { return false; }

    /// Get result types by argument types. If the function does not apply to these arguments, throw an exception.
    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments[0]->onlyNull())
            return arguments[0];

        if (arguments[0]->isNullable())
            return makeNullable(getReturnTypeImpl({removeNullable(arguments[0]), arguments[1], arguments[2]}));

        if (!checkDataType<DataTypeUInt8>(arguments[0].get()))
            throw Exception(
                fmt::format(
                    "Illegal type {} of first argument (condition) of function if. Must be UInt8.",
                    arguments[0]->getName()),
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);

        return getLeastSupertype({arguments[1], arguments[2]});
    }

    void executeImpl(Block & block, const ColumnNumbers & arguments, size_t result) const override
    {
        if (executeWithConvertedEnumBranches(block, arguments, result))
            return;
        if (executeForNullableCondition(block, arguments, result) || executeForNullThenElse(block, arguments, result)
            || executeForNullableThenElse(block, arguments, result))
            return;

        const ColumnWithTypeAndName & arg_cond = block.getByPosition(arguments[0]);
        const ColumnWithTypeAndName & arg_then = block.getByPosition(arguments[1]);
        const ColumnWithTypeAndName & arg_else = block.getByPosition(arguments[2]);

        const ColumnUInt8 * cond_col = typeid_cast<const ColumnUInt8 *>(arg_cond.column.get());
        const ColumnConst * cond_const_col = checkAndGetColumnConst<ColumnVector<UInt8>>(arg_cond.column.get());
        ColumnPtr materialized_cond_col;

        if (cond_const_col)
        {
            if (arg_then.type->equals(*arg_else.type))
            {
                block.getByPosition(result).column
                    = cond_const_col->getValue<UInt8>() ? arg_then.column : arg_else.column;
                return;
            }
            else
            {
                materialized_cond_col = cond_const_col->convertToFullColumn();
                cond_col = typeid_cast<const ColumnUInt8 *>(&*materialized_cond_col);
            }
        }

        if (cond_col)
        {
            if (!(executeLeftType<UInt8>(cond_col, block, arguments, result)
                  || executeLeftType<UInt16>(cond_col, block, arguments, result)
                  || executeLeftType<UInt32>(cond_col, block, arguments, result)
                  || executeLeftType<UInt64>(cond_col, block, arguments, result)
                  || executeLeftType<Int8>(cond_col, block, arguments, result)
                  || executeLeftType<Int16>(cond_col, block, arguments, result)
                  || executeLeftType<Int32>(cond_col, block, arguments, result)
                  || executeLeftType<Int64>(cond_col, block, arguments, result)
                  || executeLeftType<Float32>(cond_col, block, arguments, result)
                  || executeLeftType<Float64>(cond_col, block, arguments, result)
                  || executeString(cond_col, block, arguments, result)
                  || executeGenericArray(cond_col, block, arguments, result) || executeTuple(block, arguments, result)))
                throw Exception(
                    fmt::format(
                        "Illegal columns {} and {} of second (then) and third (else) arguments of function {}",
                        arg_then.column->getName(),
                        arg_else.column->getName(),
                        getName()),
                    ErrorCodes::ILLEGAL_COLUMN);
        }
        else
            throw Exception(
                fmt::format(
                    "Illegal column {} of first argument of function {}. Must be ColumnUInt8 or ColumnConstUInt8.",
                    arg_cond.column->getName(),
                    getName()),
                ErrorCodes::ILLEGAL_COLUMN);
    }
};


/// Function multiIf, which generalizes the function if.
///
/// Syntax: multiIf(cond_1, then_1, ..., cond_N, then_N, else)
/// where N >= 1.
///
/// For all 1 <= i <= N, "cond_i" has type UInt8.
/// Types of all the branches "then_i" and "else" are either of the following:
///    - numeric types for which there exists a common type;
///    - dates;
///    - dates with time;
///    - strings;
///    - arrays of such types.
///
/// Additionally the arguments, conditions or branches, support nullable types
/// and the NULL value.
class FunctionMultiIf final : public IFunction
{
public:
    static constexpr auto name = "multiIf";
    static FunctionPtr create(const Context & context);
    explicit FunctionMultiIf(const Context & context)
        : context(context){};

public:
    String getName() const override;
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    bool useDefaultImplementationForNulls() const override { return false; }
    DataTypePtr getReturnTypeImpl(const DataTypes & args) const override;
    void executeImpl(Block & block, const ColumnNumbers & args, size_t result) const override;

private:
    const Context & context;
};

} // namespace DB
