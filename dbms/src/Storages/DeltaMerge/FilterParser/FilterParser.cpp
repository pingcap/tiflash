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

#include <Common/TiFlashException.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGQueryInfo.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Storages/DeltaMerge/Filter/RSOperator.h>
#include <Storages/DeltaMerge/Filter/SessionTimezone.h>
#include <Storages/DeltaMerge/FilterParser/FilterParser.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/TiDB.h>
#include <common/logger_useful.h>

#include <magic_enum.hpp>


namespace DB
{
namespace ErrorCodes
{
extern const int COP_BAD_DAG_REQUEST;
} // namespace ErrorCodes

namespace DM
{
namespace cop
{
// This is a pre-check for rough set filter support type.
inline bool isRoughSetFilterSupportType(const Int32 field_type)
{
    switch (field_type)
    {
    case TiDB::TypeTiny:
    case TiDB::TypeShort:
    case TiDB::TypeLong:
    case TiDB::TypeLongLong:
    case TiDB::TypeInt24:
    case TiDB::TypeYear:
        return true;
    // For these date-like types, they store UTC time and ignore time_zone
    case TiDB::TypeNewDate:
    case TiDB::TypeDate:
    case TiDB::TypeTime:
    case TiDB::TypeDatetime:
    case TiDB::TypeTimestamp: // For timestamp, should take time_zone into consideration while parsing `literal`
        return true;
    case TiDB::TypeDecimal:
    case TiDB::TypeNewDecimal:
        return true;
    // For these types, should take collation into consideration. Disable them.
    case TiDB::TypeVarchar:
    case TiDB::TypeJSON:
    case TiDB::TypeTinyBlob:
    case TiDB::TypeMediumBlob:
    case TiDB::TypeLongBlob:
    case TiDB::TypeBlob:
    case TiDB::TypeVarString:
    case TiDB::TypeString:
        return false;
    // Unknown.
    case TiDB::TypeTiDBVectorFloat32:
    case TiDB::TypeFloat:
    case TiDB::TypeDouble:
    case TiDB::TypeNull:
    case TiDB::TypeBit:
    case TiDB::TypeEnum:
    case TiDB::TypeSet:
    case TiDB::TypeGeometry:
        return false;
    }
    return false;
}

bool isDateTimeAttr(const Attr & attr)
{
    return attr.type && typeid_cast<const DataTypeMyDateTime *>(removeNullable(attr.type).get());
}

const TiDB::ColumnInfo & getScanColumn(const tipb::Expr & expr, const TiDB::ColumnInfos & scan_column_infos)
{
    assert(isColumnExpr(expr));
    auto column_index = decodeDAGInt64(expr.val());
    if (column_index < 0 || column_index >= static_cast<Int64>(scan_column_infos.size()))
    {
        throw TiFlashException(
            Errors::Coprocessor::BadRequest,
            "Column index out of bound: {}, should in [0,{})",
            column_index,
            scan_column_infos.size());
    }
    return scan_column_infos[column_index];
}

inline RSOperatorPtr parseTiCompareExpr( //
    const tipb::Expr & expr,
    const FilterParser::RSFilterType filter_type,
    const TiDB::ColumnInfos & scan_column_infos,
    const FilterParser::ColumnIDToAttrMap & id_to_attr,
    const TimezoneInfo & timezone_info)
{
    if (unlikely(expr.children_size() != 2 && filter_type != FilterParser::RSFilterType::In))
        return createUnsupported(fmt::format(
            "{} with {} children is not supported",
            tipb::ScalarFuncSig_Name(expr.sig()),
            expr.children_size()));

    // Support three types of expression:
    // 1. op(column, literal), in sql: column op literal
    // 2. op(literal, column), in sql: literal op column
    // 3. in(coloumn, literal1, literal2, ...), in sql: column in (literal1, literal2, ...)
    // op is one of: =, !=, >, >=, <, <=

    Attr attr;
    std::vector<Field> values;
    bool is_timestamp_column = false;
    bool is_decimal_column = false;
    for (const auto & child : expr.children())
    {
        if (isColumnExpr(child))
        {
            const auto column_type = child.field_type().tp();
            is_timestamp_column = (column_type == TiDB::TypeTimestamp);
            is_decimal_column = (column_type == TiDB::TypeDecimal || column_type == TiDB::TypeNewDecimal);
            break;
        }
    }
    int column_expr_child_idx = -1;
    for (int child_idx = 0; child_idx < expr.children_size(); ++child_idx)
    {
        const auto & child = expr.children(child_idx);
        if (isColumnExpr(child))
        {
            // If iter to the second column, return unsupported.
            if (column_expr_child_idx == -1)
                column_expr_child_idx = child_idx;
            else
                return createUnsupported(fmt::format(
                    "Multiple ColumnRef in expression is not supported, sig={}",
                    tipb::ScalarFuncSig_Name(expr.sig())));

            if (unlikely(!child.has_field_type()))
                return createUnsupported(fmt::format(
                    "ColumnRef with no field type is not supported, sig={}",
                    tipb::ScalarFuncSig_Name(expr.sig())));

            auto field_type = child.field_type().tp();
            if (!isRoughSetFilterSupportType(field_type))
                return createUnsupported(fmt::format(
                    "ColumnRef with field type is not supported, sig={} field_type={}",
                    tipb::ScalarFuncSig_Name(expr.sig()),
                    field_type));

            auto col_id = getScanColumn(child, scan_column_infos).id;
            attr = id_to_attr.at(col_id);
        }
        else if (isLiteralExpr(child))
        {
            Field value = decodeLiteral(child);
            const bool is_decimal_literal = child.tp() == tipb::ExprType::MysqlDecimal;
            if (!value.isNull() && is_decimal_column != is_decimal_literal)
            {
                return createUnsupported(fmt::format(
                    "Mixed decimal comparison is not supported, sig={} column_decimal={} literal_type={}",
                    tipb::ScalarFuncSig_Name(expr.sig()),
                    is_decimal_column,
                    tipb::ExprType_Name(child.tp())));
            }
            if (is_timestamp_column)
            {
                auto literal_type = child.field_type().tp();
                if (unlikely(literal_type != TiDB::TypeTimestamp && literal_type != TiDB::TypeDatetime))
                    return createUnsupported(fmt::format(
                        "Compare timestamp column with literal type is not supported, sig={} literal_type={}",
                        tipb::ScalarFuncSig_Name(expr.sig()),
                        literal_type));
                // DATETIME literals already use session wall time. TIMESTAMP
                // literals carry UTC and must use the column's session domain.
                if (literal_type == TiDB::TypeTimestamp && !timezone_info.is_utc_timezone && !value.isNull())
                {
                    UInt64 session_value = value.get<UInt64>();
                    const auto year = MyDateTime(session_value).year;
                    if (session_value != 0 && (year < 1970 || year > 2038))
                        return createUnsupported("TIMESTAMP literal is outside the supported UTC range");
                    try
                    {
                        if (timezone_info.is_name_based)
                            convertTimeZone(
                                session_value,
                                session_value,
                                DateLUT::instance("UTC"),
                                *timezone_info.timezone);
                        else
                            convertTimeZoneByOffset(session_value, session_value, true, timezone_info.timezone_offset);
                    }
                    catch (const Exception &)
                    {
                        return createUnsupported("TIMESTAMP literal cannot be projected to session timezone");
                    }
                    value = Field(session_value);
                }
            }
            values.push_back(value);
        }
        else
        {
            // Any other type of child is not supported, like: ScalarFunc.
            // case like `cast(a as signed) > 1`, `a in (0, cast(a as signed))` is not supported.
            return createUnsupported(fmt::format(
                "Unknown child type, sig={} child_tp={}",
                tipb::ScalarFuncSig_Name(expr.sig()),
                tipb::ExprType_Name(child.tp())));
        }
    }

    // At least one ColumnRef and one Literal
    if (unlikely(column_expr_child_idx == -1))
        return createUnsupported("No ColumnRef in expression");
    if (unlikely(values.empty()))
        return createUnsupported("No Literal in expression");
    // For compare expression, only support one Literal
    if (unlikely(values.size() > 1 && filter_type != FilterParser::RSFilterType::In))
        return createUnsupported(
            fmt::format("Multiple Literal in compare expression is not supported, size={}", values.size()));
    // For In type, the first child must be ColumnRef
    if (column_expr_child_idx != 0 && filter_type == FilterParser::RSFilterType::In)
        return createUnsupported("the first child of In expression must be ColumnRef");

    // The request ColumnRef type decides whether to project timestamps, but the
    // min/max index follows the schema type. Reject a timestamp declaration on a
    // non-datetime column instead of reinterpreting the index as ColumnUInt64.
    if (is_timestamp_column && !isDateTimeAttr(attr))
        return createUnsupported("Timestamp filter declared on a non-datetime column");

    const auto wrap_timezone = [&](RSOperatorPtr op) -> RSOperatorPtr {
        if (is_timestamp_column && !timezone_info.is_utc_timezone)
            return std::make_shared<SessionTimezone>(std::move(op), attr, timezone_info);
        return op;
    };
    bool inverse_cmp = column_expr_child_idx == 1;
    switch (filter_type)
    {
    case FilterParser::RSFilterType::Equal:
        return wrap_timezone(createEqual(attr, values[0]));
    case FilterParser::RSFilterType::NullEqual:
        if (values[0].isNull())
            return createIsNull(attr);
        return wrap_timezone(createNullEqual(attr, values[0]));
    case FilterParser::RSFilterType::NotEqual:
        return wrap_timezone(createNotEqual(attr, values[0]));
    case FilterParser::RSFilterType::Greater:
        return wrap_timezone(inverse_cmp ? createLess(attr, values[0]) : createGreater(attr, values[0]));
    case FilterParser::RSFilterType::GreaterEqual:
        return wrap_timezone(inverse_cmp ? createLessEqual(attr, values[0]) : createGreaterEqual(attr, values[0]));
    case FilterParser::RSFilterType::Less:
        return wrap_timezone(inverse_cmp ? createGreater(attr, values[0]) : createLess(attr, values[0]));
    case FilterParser::RSFilterType::LessEqual:
        return wrap_timezone(inverse_cmp ? createGreaterEqual(attr, values[0]) : createLessEqual(attr, values[0]));
    case FilterParser::RSFilterType::In:
        return wrap_timezone(createIn(attr, values));
    default:
        return createUnsupported(fmt::format("Unknown compare type: {}", tipb::ExprType_Name(expr.tp())));
    }
}

// Check the collation of the LIKE expression itself. The evaluator uses a
// different matcher when the new collation protocol (negative ID) is absent.
bool supportsNGramLikeCollation(const tipb::Expr & expr)
{
    using Collator = TiDB::ITiDBCollator;
    switch (expr.field_type().collate())
    {
    case -Collator::UTF8MB4_BIN:
    case -Collator::UTF8_BIN:
    case -Collator::BINARY:
        return true;
    default:
        return false;
    }
}

bool isTextType(Int32 tp)
{
    switch (tp)
    {
    case TiDB::TypeString:
    case TiDB::TypeVarString:
    case TiDB::TypeVarchar:
    case TiDB::TypeTinyBlob:
    case TiDB::TypeBlob:
    case TiDB::TypeMediumBlob:
    case TiDB::TypeLongBlob:
        return true;
    default:
        return false;
    }
}

RSOperatorPtr parseTiLikeExpr(
    const tipb::Expr & expr,
    const TiDB::ColumnInfos & scan_column_infos,
    const FilterParser::ColumnIDToAttrMap & id_to_attr)
{
    if (expr.children_size() != 3 || !supportsNGramLikeCollation(expr))
        return createUnsupported("LIKE requires three arguments and a supported binary collation");

    const auto & input = expr.children(0);
    // Lower returns binary input unchanged. LowerUTF8 applies the same
    // per-character lowercase mapping as the Bloom filter.
    const bool is_lower = isScalarFunctionExpr(input)
        && (input.sig() == tipb::ScalarFuncSig::Lower || input.sig() == tipb::ScalarFuncSig::LowerUTF8);
    if (is_lower && (input.children_size() != 1 || !isTextType(input.field_type().tp())))
        return createUnsupported("Unexpected LOWER arguments or result type");
    const auto & column = is_lower ? input.children(0) : input;
    if (!isColumnExpr(column) || !isTextType(column.field_type().tp()) || column.val().size() != sizeof(Int64))
        return createUnsupported("LIKE requires a text column or LOWER(text column)");

    const auto & pattern = expr.children(1);
    if ((pattern.tp() != tipb::ExprType::String && pattern.tp() != tipb::ExprType::Bytes)
        || (pattern.has_field_type() && !isTextType(pattern.field_type().tp())))
        return createUnsupported("LIKE requires a string literal pattern");

    const auto & escape = expr.children(2);
    if ((escape.tp() != tipb::ExprType::Int64 && escape.tp() != tipb::ExprType::Uint64)
        || escape.val().size() != sizeof(Int64))
        return createUnsupported("LIKE requires an integer literal escape");
    const auto escape_value = escape.tp() == tipb::ExprType::Uint64 ? decodeDAGUInt64(escape.val())
                                                                    : static_cast<UInt64>(decodeDAGInt64(escape.val()));
    if (escape_value > 0x7f)
        return createUnsupported("LIKE requires an ASCII escape");

    const auto & source = getScanColumn(column, scan_column_infos);
    if (source.hasGeneratedColumnFlag() || !isTextType(source.tp))
        return createUnsupported("LIKE requires a stored text column");
    const auto & attr = id_to_attr.at(source.id);
    if (!attr.type || !removeNullable(attr.type)->isString())
        return createUnsupported("LIKE requires a stored string column");
    const bool has_lower_utf8_input = is_lower && input.sig() == tipb::ScalarFuncSig::LowerUTF8;
    return createLike(attr, decodeLiteral(pattern), static_cast<char>(escape_value), has_lower_utf8_input);
}

RSOperatorPtr parseTiExpr(
    const tipb::Expr & expr,
    const TiDB::ColumnInfos & scan_column_infos,
    const FilterParser::ColumnIDToAttrMap & id_to_attr,
    const TimezoneInfo & timezone_info,
    const LoggerPtr & log,
    bool allow_ngram)
{
    if (unlikely(!isFunctionExpr(expr)))
        return createUnsupported(
            fmt::format("child of logical and is not function, expr.tp={}", tipb::ExprType_Name(expr.tp())));
    if (unlikely(isAggFunctionExpr(expr)))
        return createUnsupported(
            fmt::format("agg function is not support, expr.tp={}", tipb::ExprType_Name(expr.tp())));

    String reason = fmt::format("{} is not supported", tipb::ScalarFuncSig_Name(expr.sig()));
    if (auto iter = FilterParser::scalar_func_rs_filter_map.find(expr.sig());
        iter != FilterParser::scalar_func_rs_filter_map.end())
    {
        FilterParser::RSFilterType filter_type = iter->second;
        switch (filter_type)
        {
        // Not/And/Or only support when the child is FunctionExpr, thus expr like `a and null` can not do filter here.
        // If later we want to support Not/And/Or do filter not only FunctionExpr but also ColumnExpr and Literal,
        // we must take a special consideration about null value, due to we just ignore the null value in other filter(such as equal, greater, etc.)
        // Therefore, null value may bring some extra correctness problem if we expand Not/And/Or filtering areas.
        case FilterParser::RSFilterType::Not:
        {
            if (unlikely(expr.children_size() != 1))
                return createUnsupported(
                    fmt::format("logical not with {} children is not supported", expr.children_size()));

            if (const auto & child = expr.children(0); likely(isFunctionExpr(child)))
                return createNot(
                    parseTiExpr(child, scan_column_infos, id_to_attr, timezone_info, log, /*allow_ngram*/ false));
            else
                return createUnsupported(fmt::format(
                    "child of logical not is not function, child_type={}",
                    tipb::ExprType_Name(child.tp())));
            break;
        }

        case FilterParser::RSFilterType::And:
        case FilterParser::RSFilterType::Or:
        {
            RSOperators children;
            for (const auto & child : expr.children())
            {
                if (likely(isFunctionExpr(child)))
                    children.emplace_back(parseTiExpr(
                        child,
                        scan_column_infos,
                        id_to_attr,
                        timezone_info,
                        log,
                        allow_ngram && filter_type == FilterParser::RSFilterType::And));
                else
                    children.emplace_back(createUnsupported(fmt::format(
                        "child of logical operator is not function, child_type={}",
                        tipb::ExprType_Name(child.tp()))));
            }
            if (expr.sig() == tipb::ScalarFuncSig::LogicalAnd)
                return createAnd(children);
            else
                return createOr(children);
        }

        case FilterParser::RSFilterType::Equal:
        case FilterParser::RSFilterType::NullEqual:
        case FilterParser::RSFilterType::NotEqual:
        case FilterParser::RSFilterType::Greater:
        case FilterParser::RSFilterType::GreaterEqual:
        case FilterParser::RSFilterType::Less:
        case FilterParser::RSFilterType::LessEqual:
        case FilterParser::RSFilterType::In:
            return parseTiCompareExpr(expr, filter_type, scan_column_infos, id_to_attr, timezone_info);

        case FilterParser::RSFilterType::IsNull:
        {
            // for IsNULL filter, we only support do filter when the child is ColumnExpr.
            // That is, we only do filter when the statement likes `where a is null`, but not `where (a > 1) is null`
            // because in other filter calculation(like Equal/Less/LessEqual/Greater/GreateEqual/NotEqual), we just make filter ignoring the null value.
            // Therefore, if we support IsNull with sub expr, there could be correctness problem.
            // For example, we have a table t(a int, b int), and the data is: (1, 2), (0, null), (null, 1)
            // and then we execute `select * from t where (a > 1) is null`, we want to get (null, 1)
            // but in RSResult (a > 1), we will get the result RSResult::None, and then we think the result is the empty set.
            if (unlikely(expr.children_size() != 1))
            {
                return createUnsupported(
                    fmt::format("filter IsNull with {} children is not supported", expr.children_size()));
            }

            const auto & child = expr.children(0);
            if (likely(isColumnExpr(child)))
            {
                auto field_type = child.field_type().tp();
                if (isRoughSetFilterSupportType(field_type))
                {
                    auto col_id = getScanColumn(child, scan_column_infos).id;
                    const auto & attr = id_to_attr.at(col_id);
                    return createIsNull(attr);
                }
                return createUnsupported(
                    fmt::format("ColumnRef with field type is not supported, filed_type={}", field_type));
            }
            else
            {
                return createUnsupported(
                    fmt::format("child of IsNull is not ColumnRef, expr_tp={}", tipb::ExprType_Name(child.tp())));
            }
            break;
        }
        case FilterParser::RSFilterType::Like:
            return allow_ngram ? parseTiLikeExpr(expr, scan_column_infos, id_to_attr) : createUnsupported(reason);
        // Unsupported filter type:
        case FilterParser::RSFilterType::Unsupported:
            return createUnsupported(reason);
        }
    }
    return createUnsupported(reason);
}

} // namespace cop


RSOperatorPtr FilterParser::parseDAGQuery(
    const DAGQueryInfo & dag_info,
    const TiDB::ColumnInfos & scan_column_infos,
    const ColumnIDToAttrMap & id_to_attr,
    const LoggerPtr & log,
    bool enable_ngram)
{
    /// By default, multiple conditions with operator "and"
    RSOperators children;
    children.reserve(dag_info.filters.size() + dag_info.pushed_down_filters.size());
    for (const auto & filter : dag_info.filters)
    {
        children.emplace_back(
            cop::parseTiExpr(filter, scan_column_infos, id_to_attr, dag_info.timezone_info, log, enable_ngram));
    }
    for (const auto & filter : dag_info.pushed_down_filters)
    {
        children.emplace_back(
            cop::parseTiExpr(filter, scan_column_infos, id_to_attr, dag_info.timezone_info, log, enable_ngram));
    }

    if (children.empty())
        return EMPTY_RS_OPERATOR;
    else if (children.size() == 1)
        return children[0];
    else
        return createAnd(children);
}

RSOperatorPtr FilterParser::parseRFInExpr(
    const tipb::RuntimeFilterType rf_type,
    const tipb::Expr & target_expr,
    const std::optional<Attr> & target_attr,
    const std::set<Field> & setElements,
    const TimezoneInfo & timezone_info)
{
    switch (rf_type)
    {
    case tipb::IN:
    {
        if (!isColumnExpr(target_expr) || !target_attr)
            return createUnsupported(fmt::format(
                "rf target expr is {}",
                target_attr.has_value() ? fmt::format("not column expr, tp={}", tipb::ExprType_Name(target_expr.tp()))
                                        : "not found"));
        const auto & attr = *target_attr;
        Fields values(setElements.begin(), setElements.end());
        auto op = createIn(attr, values);
        if (target_expr.field_type().tp() == TiDB::TypeTimestamp && !timezone_info.is_utc_timezone)
        {
            if (!cop::isDateTimeAttr(attr))
                return createUnsupported("Timestamp runtime filter declared on a non-datetime column");
            // Runtime values already use session time, which can map to two UTC
            // instants during a DST fold. Project pack bounds instead of values.
            return std::make_shared<SessionTimezone>(std::move(op), attr, timezone_info);
        }
        return op;
    }
    case tipb::MIN_MAX:
    case tipb::BLOOM_FILTER:
        return createUnsupported("function params should be in predicate");
    }
}

std::optional<Attr> FilterParser::createAttr(
    const tipb::Expr & expr,
    const TiDB::ColumnInfos & scan_column_infos,
    const ColumnDefines & table_column_defines)
{
    if (!isColumnExpr(expr))
    {
        return std::nullopt;
    }
    auto col_id = cop::getScanColumn(expr, scan_column_infos).id;
    // TiDB may request a hidden commit_ts column in TableScan with a special ColumnID.
    // In TiFlash it is stored in `_INTERNAL_VERSION` (VersionColumnID), so create an alias mapping.
    if (unlikely(col_id == MutSup::extra_commit_ts_col_id))
        col_id = MutSup::version_col_id;
    auto it = std::find_if( //
        table_column_defines.cbegin(),
        table_column_defines.cend(),
        [col_id](const ColumnDefine & cd) { return cd.id == col_id; });
    if (it != table_column_defines.cend())
    {
        return Attr{.col_name = it->name, .col_id = it->id, .type = it->type};
    }
    return std::nullopt;
}

bool FilterParser::isRSFilterSupportType(const Int32 field_type)
{
    return cop::isRoughSetFilterSupportType(field_type);
}

std::unordered_map<tipb::ScalarFuncSig, FilterParser::RSFilterType> FilterParser::scalar_func_rs_filter_map{
    /*
        {tipb::ScalarFuncSig::CastIntAsInt, "cast"},
        {tipb::ScalarFuncSig::CastIntAsReal, "cast"},
        {tipb::ScalarFuncSig::CastIntAsString, "cast"},
        {tipb::ScalarFuncSig::CastIntAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastIntAsTime, "cast"},
        {tipb::ScalarFuncSig::CastIntAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastIntAsJson, "cast"},

        {tipb::ScalarFuncSig::CastRealAsInt, "cast"},
        {tipb::ScalarFuncSig::CastRealAsReal, "cast"},
        {tipb::ScalarFuncSig::CastRealAsString, "cast"},
        {tipb::ScalarFuncSig::CastRealAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastRealAsTime, "cast"},
        {tipb::ScalarFuncSig::CastRealAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastRealAsJson, "cast"},

        {tipb::ScalarFuncSig::CastDecimalAsInt, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsReal, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsString, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsTime, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastDecimalAsJson, "cast"},

        {tipb::ScalarFuncSig::CastStringAsInt, "cast"},
        {tipb::ScalarFuncSig::CastStringAsReal, "cast"},
        {tipb::ScalarFuncSig::CastStringAsString, "cast"},
        {tipb::ScalarFuncSig::CastStringAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastStringAsTime, "cast"},
        {tipb::ScalarFuncSig::CastStringAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastStringAsJson, "cast"},

        {tipb::ScalarFuncSig::CastTimeAsInt, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsReal, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsString, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsTime, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastTimeAsJson, "cast"},

        {tipb::ScalarFuncSig::CastDurationAsInt, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsReal, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsString, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsTime, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastDurationAsJson, "cast"},

        {tipb::ScalarFuncSig::CastJsonAsInt, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsReal, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsString, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsDecimal, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsTime, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsDuration, "cast"},
        {tipb::ScalarFuncSig::CastJsonAsJson, "cast"},

        {tipb::ScalarFuncSig::CoalesceInt, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceReal, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceString, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceDecimal, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceTime, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceDuration, "coalesce"},
        {tipb::ScalarFuncSig::CoalesceJson, "coalesce"},
        */

    {tipb::ScalarFuncSig::LTInt, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTReal, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTString, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTDecimal, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTTime, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTDuration, FilterParser::RSFilterType::Less},
    {tipb::ScalarFuncSig::LTJson, FilterParser::RSFilterType::Less},

    {tipb::ScalarFuncSig::LEInt, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LEReal, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LEString, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LEDecimal, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LETime, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LEDuration, FilterParser::RSFilterType::LessEqual},
    {tipb::ScalarFuncSig::LEJson, FilterParser::RSFilterType::LessEqual},

    {tipb::ScalarFuncSig::GTInt, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTReal, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTString, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTDecimal, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTTime, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTDuration, FilterParser::RSFilterType::Greater},
    {tipb::ScalarFuncSig::GTJson, FilterParser::RSFilterType::Greater},

    // {tipb::ScalarFuncSig::GreatestInt, "greatest"},
    // {tipb::ScalarFuncSig::GreatestReal, "greatest"},
    // {tipb::ScalarFuncSig::GreatestString, "greatest"},
    // {tipb::ScalarFuncSig::GreatestDecimal, "greatest"},
    // {tipb::ScalarFuncSig::GreatestTime, "greatest"},

    // {tipb::ScalarFuncSig::LeastInt, "least"},
    // {tipb::ScalarFuncSig::LeastReal, "least"},
    // {tipb::ScalarFuncSig::LeastString, "least"},
    // {tipb::ScalarFuncSig::LeastDecimal, "least"},
    // {tipb::ScalarFuncSig::LeastTime, "least"},

    //{tipb::ScalarFuncSig::IntervalInt, "cast"},
    //{tipb::ScalarFuncSig::IntervalReal, "cast"},

    {tipb::ScalarFuncSig::GEInt, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GEReal, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GEString, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GEDecimal, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GETime, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GEDuration, FilterParser::RSFilterType::GreaterEqual},
    {tipb::ScalarFuncSig::GEJson, FilterParser::RSFilterType::GreaterEqual},

    {tipb::ScalarFuncSig::EQInt, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQReal, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQString, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQDecimal, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQTime, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQDuration, FilterParser::RSFilterType::Equal},
    {tipb::ScalarFuncSig::EQJson, FilterParser::RSFilterType::Equal},

    {tipb::ScalarFuncSig::NEInt, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NEReal, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NEString, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NEDecimal, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NETime, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NEDuration, FilterParser::RSFilterType::NotEqual},
    {tipb::ScalarFuncSig::NEJson, FilterParser::RSFilterType::NotEqual},

    {tipb::ScalarFuncSig::NullEQInt, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQReal, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQString, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQDecimal, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQTime, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQDuration, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQJson, FilterParser::RSFilterType::NullEqual},
    {tipb::ScalarFuncSig::NullEQVectorFloat32, FilterParser::RSFilterType::NullEqual},

    // {tipb::ScalarFuncSig::PlusReal, "plus"},
    // {tipb::ScalarFuncSig::PlusDecimal, "plus"},
    // {tipb::ScalarFuncSig::PlusInt, "plus"},

    // {tipb::ScalarFuncSig::MinusReal, "minus"},
    // {tipb::ScalarFuncSig::MinusDecimal, "minus"},
    // {tipb::ScalarFuncSig::MinusInt, "minus"},

    // {tipb::ScalarFuncSig::MultiplyReal, "multiply"},
    // {tipb::ScalarFuncSig::MultiplyDecimal, "multiply"},
    // {tipb::ScalarFuncSig::MultiplyInt, "multiply"},

    // {tipb::ScalarFuncSig::DivideReal, "divide"},
    // {tipb::ScalarFuncSig::DivideDecimal, "divide"},
    // {tipb::ScalarFuncSig::IntDivideInt, "intDiv"},
    // {tipb::ScalarFuncSig::IntDivideDecimal, "divide"},

    // {tipb::ScalarFuncSig::ModReal, "modulo"},
    // {tipb::ScalarFuncSig::ModDecimal, "modulo"},
    // {tipb::ScalarFuncSig::ModInt, "modulo"},

    // {tipb::ScalarFuncSig::MultiplyIntUnsigned, "multiply"},

    // {tipb::ScalarFuncSig::AbsInt, "abs"},
    // {tipb::ScalarFuncSig::AbsUInt, "abs"},
    // {tipb::ScalarFuncSig::AbsReal, "abs"},
    // {tipb::ScalarFuncSig::AbsDecimal, "abs"},

    // {tipb::ScalarFuncSig::CeilIntToDec, "ceil"},
    // {tipb::ScalarFuncSig::CeilIntToInt, "ceil"},
    // {tipb::ScalarFuncSig::CeilDecToInt, "ceil"},
    // {tipb::ScalarFuncSig::CeilDecToDec, "ceil"},
    // {tipb::ScalarFuncSig::CeilReal, "ceil"},

    // {tipb::ScalarFuncSig::FloorIntToDec, "floor"},
    // {tipb::ScalarFuncSig::FloorIntToInt, "floor"},
    // {tipb::ScalarFuncSig::FloorDecToInt, "floor"},
    // {tipb::ScalarFuncSig::FloorDecToDec, "floor"},
    // {tipb::ScalarFuncSig::FloorReal, "floor"},

    //{tipb::ScalarFuncSig::RoundReal, "round"},
    //{tipb::ScalarFuncSig::RoundInt, "round"},
    //{tipb::ScalarFuncSig::RoundDec, "round"},
    //{tipb::ScalarFuncSig::RoundWithFracReal, "cast"},
    //{tipb::ScalarFuncSig::RoundWithFracInt, "cast"},
    //{tipb::ScalarFuncSig::RoundWithFracDec, "cast"},

    //{tipb::ScalarFuncSig::Log1Arg, "log"},
    //{tipb::ScalarFuncSig::Log2Args, "cast"},
    //{tipb::ScalarFuncSig::Log2, "log2"},
    //{tipb::ScalarFuncSig::Log10, "log10"},

    //{tipb::ScalarFuncSig::Rand, "rand"},
    //{tipb::ScalarFuncSig::RandWithSeed, "cast"},

    //{tipb::ScalarFuncSig::Pow, "pow"},
    //{tipb::ScalarFuncSig::Conv, "cast"},
    //{tipb::ScalarFuncSig::CRC32, "cast"},
    //{tipb::ScalarFuncSig::Sign, "cast"},

    //{tipb::ScalarFuncSig::Sqrt, "sqrt"},
    //{tipb::ScalarFuncSig::Acos, "acos"},
    //{tipb::ScalarFuncSig::Asin, "asin"},
    //{tipb::ScalarFuncSig::Atan1Arg, "atan"},
    //{tipb::ScalarFuncSig::Atan2Args, "cast"},
    //{tipb::ScalarFuncSig::Cos, "cos"},
    //{tipb::ScalarFuncSig::Cot, "cast"},
    //{tipb::ScalarFuncSig::Degrees, "cast"},
    //{tipb::ScalarFuncSig::Exp, "exp"},
    //{tipb::ScalarFuncSig::PI, "cast"},
    //{tipb::ScalarFuncSig::Radians, "cast"},
    // {tipb::ScalarFuncSig::Sin, "sin"},
    // {tipb::ScalarFuncSig::Tan, "tan"},
    // {tipb::ScalarFuncSig::TruncateInt, "trunc"},
    // {tipb::ScalarFuncSig::TruncateReal, "trunc"},
    //{tipb::ScalarFuncSig::TruncateDecimal, "cast"},

    {tipb::ScalarFuncSig::LogicalAnd, FilterParser::RSFilterType::And},
    {tipb::ScalarFuncSig::LogicalOr, FilterParser::RSFilterType::Or},
    // {tipb::ScalarFuncSig::LogicalXor, "xor"},
    {tipb::ScalarFuncSig::UnaryNotDecimal, FilterParser::RSFilterType::Not},
    {tipb::ScalarFuncSig::UnaryNotInt, FilterParser::RSFilterType::Not},
    {tipb::ScalarFuncSig::UnaryNotReal, FilterParser::RSFilterType::Not},

    // {tipb::ScalarFuncSig::UnaryMinusInt, "negate"},
    // {tipb::ScalarFuncSig::UnaryMinusReal, "negate"},
    // {tipb::ScalarFuncSig::UnaryMinusDecimal, "negate"},

    {tipb::ScalarFuncSig::DecimalIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::DurationIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::RealIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::StringIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::TimeIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::IntIsNull, FilterParser::RSFilterType::IsNull},
    {tipb::ScalarFuncSig::JsonIsNull, FilterParser::RSFilterType::IsNull},

    //{tipb::ScalarFuncSig::BitAndSig, "cast"},
    //{tipb::ScalarFuncSig::BitOrSig, "cast"},
    //{tipb::ScalarFuncSig::BitXorSig, "cast"},
    //{tipb::ScalarFuncSig::BitNegSig, "cast"},
    //{tipb::ScalarFuncSig::IntIsTrue, "cast"},
    //{tipb::ScalarFuncSig::RealIsTrue, "cast"},
    //{tipb::ScalarFuncSig::DecimalIsTrue, "cast"},
    //{tipb::ScalarFuncSig::IntIsFalse, "cast"},
    //{tipb::ScalarFuncSig::RealIsFalse, "cast"},
    //{tipb::ScalarFuncSig::DecimalIsFalse, "cast"},

    //{tipb::ScalarFuncSig::LeftShift, "cast"},
    //{tipb::ScalarFuncSig::RightShift, "cast"},

    //{tipb::ScalarFuncSig::BitCount, "cast"},
    //{tipb::ScalarFuncSig::GetParamString, "cast"},
    //{tipb::ScalarFuncSig::GetVar, "cast"},
    //{tipb::ScalarFuncSig::RowSig, "cast"},
    //{tipb::ScalarFuncSig::SetVar, "cast"},
    //{tipb::ScalarFuncSig::ValuesDecimal, "cast"},
    //{tipb::ScalarFuncSig::ValuesDuration, "cast"},
    //{tipb::ScalarFuncSig::ValuesInt, "cast"},
    //{tipb::ScalarFuncSig::ValuesJSON, "cast"},
    //{tipb::ScalarFuncSig::ValuesReal, "cast"},
    //{tipb::ScalarFuncSig::ValuesString, "cast"},
    //{tipb::ScalarFuncSig::ValuesTime, "cast"},

    {tipb::ScalarFuncSig::InInt, FilterParser::RSFilterType::In},
    {tipb::ScalarFuncSig::InReal, FilterParser::RSFilterType::In},
    {tipb::ScalarFuncSig::InString, FilterParser::RSFilterType::In},
    {tipb::ScalarFuncSig::InDecimal, FilterParser::RSFilterType::In},
    {tipb::ScalarFuncSig::InTime, FilterParser::RSFilterType::In},
    {tipb::ScalarFuncSig::InDuration, FilterParser::RSFilterType::In},
    // {tipb::ScalarFuncSig::InJson, "in"},

    // {tipb::ScalarFuncSig::IfNullInt, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullReal, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullString, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullDecimal, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullTime, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullDuration, "ifNull"},
    // {tipb::ScalarFuncSig::IfNullJson, "ifNull"},

    // {tipb::ScalarFuncSig::IfInt, "if"},
    // {tipb::ScalarFuncSig::IfReal, "if"},
    // {tipb::ScalarFuncSig::IfString, "if"},
    // {tipb::ScalarFuncSig::IfDecimal, "if"},
    // {tipb::ScalarFuncSig::IfTime, "if"},
    // {tipb::ScalarFuncSig::IfDuration, "if"},
    // {tipb::ScalarFuncSig::IfJson, "if"},

    //todo need further check for caseWithExpression and multiIf
    //{tipb::ScalarFuncSig::CaseWhenInt, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenReal, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenString, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenDecimal, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenTime, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenDuration, "caseWithExpression"},
    //{tipb::ScalarFuncSig::CaseWhenJson, "caseWithExpression"},

    //{tipb::ScalarFuncSig::AesDecrypt, "cast"},
    //{tipb::ScalarFuncSig::AesEncrypt, "cast"},
    //{tipb::ScalarFuncSig::Compress, "cast"},
    //{tipb::ScalarFuncSig::MD5, "cast"},
    //{tipb::ScalarFuncSig::Password, "cast"},
    //{tipb::ScalarFuncSig::RandomBytes, "cast"},
    //{tipb::ScalarFuncSig::SHA1, "cast"},
    //{tipb::ScalarFuncSig::SHA2, "cast"},
    //{tipb::ScalarFuncSig::Uncompress, "cast"},
    //{tipb::ScalarFuncSig::UncompressedLength, "cast"},

    //{tipb::ScalarFuncSig::Database, "cast"},
    //{tipb::ScalarFuncSig::FoundRows, "cast"},
    //{tipb::ScalarFuncSig::CurrentUser, "cast"},
    //{tipb::ScalarFuncSig::User, "cast"},
    //{tipb::ScalarFuncSig::ConnectionID, "cast"},
    //{tipb::ScalarFuncSig::LastInsertID, "cast"},
    //{tipb::ScalarFuncSig::LastInsertIDWithID, "cast"},
    //{tipb::ScalarFuncSig::Version, "cast"},
    //{tipb::ScalarFuncSig::TiDBVersion, "cast"},
    //{tipb::ScalarFuncSig::RowCount, "cast"},

    //{tipb::ScalarFuncSig::Sleep, "cast"},
    //{tipb::ScalarFuncSig::Lock, "cast"},
    //{tipb::ScalarFuncSig::ReleaseLock, "cast"},
    //{tipb::ScalarFuncSig::DecimalAnyValue, "cast"},
    //{tipb::ScalarFuncSig::DurationAnyValue, "cast"},
    //{tipb::ScalarFuncSig::IntAnyValue, "cast"},
    //{tipb::ScalarFuncSig::JSONAnyValue, "cast"},
    //{tipb::ScalarFuncSig::RealAnyValue, "cast"},
    //{tipb::ScalarFuncSig::StringAnyValue, "cast"},
    //{tipb::ScalarFuncSig::TimeAnyValue, "cast"},
    //{tipb::ScalarFuncSig::InetAton, "cast"},
    //{tipb::ScalarFuncSig::InetNtoa, "cast"},
    //{tipb::ScalarFuncSig::Inet6Aton, "cast"},
    //{tipb::ScalarFuncSig::Inet6Ntoa, "cast"},
    //{tipb::ScalarFuncSig::IsIPv4, "cast"},
    //{tipb::ScalarFuncSig::IsIPv4Compat, "cast"},
    //{tipb::ScalarFuncSig::IsIPv4Mapped, "cast"},
    //{tipb::ScalarFuncSig::IsIPv6, "cast"},
    //{tipb::ScalarFuncSig::UUID, "cast"},

    {tipb::ScalarFuncSig::LikeSig, FilterParser::RSFilterType::Like},
    //{tipb::ScalarFuncSig::RegexpBinarySig, "cast"},
    //{tipb::ScalarFuncSig::RegexpSig, "cast"},

    //{tipb::ScalarFuncSig::JsonExtractSig, "cast"},
    //{tipb::ScalarFuncSig::JsonUnquoteSig, "cast"},
    //{tipb::ScalarFuncSig::JsonTypeSig, "cast"},
    //{tipb::ScalarFuncSig::JsonSetSig, "cast"},
    //{tipb::ScalarFuncSig::JsonInsertSig, "cast"},
    //{tipb::ScalarFuncSig::JsonReplaceSig, "cast"},
    //{tipb::ScalarFuncSig::JsonRemoveSig, "cast"},
    //{tipb::ScalarFuncSig::JsonMergeSig, "cast"},
    //{tipb::ScalarFuncSig::JsonObjectSig, "cast"},
    //{tipb::ScalarFuncSig::JsonArraySig, "cast"},
    //{tipb::ScalarFuncSig::JsonValidJsonSig, "cast"},
    //{tipb::ScalarFuncSig::JsonContainsSig, "cast"},
    //{tipb::ScalarFuncSig::JsonArrayAppendSig, "cast"},
    //{tipb::ScalarFuncSig::JsonArrayInsertSig, "cast"},
    //{tipb::ScalarFuncSig::JsonMergePatchSig, "cast"},
    //{tipb::ScalarFuncSig::JsonMergePreserveSig, "cast"},
    //{tipb::ScalarFuncSig::JsonContainsPathSig, "cast"},
    //{tipb::ScalarFuncSig::JsonPrettySig, "cast"},
    //{tipb::ScalarFuncSig::JsonQuoteSig, "cast"},
    //{tipb::ScalarFuncSig::JsonSearchSig, "cast"},
    //{tipb::ScalarFuncSig::JsonStorageSizeSig, "cast"},
    //{tipb::ScalarFuncSig::JsonDepthSig, "cast"},
    //{tipb::ScalarFuncSig::JsonKeysSig, "cast"},
    //{tipb::ScalarFuncSig::JsonLengthSig, "cast"},
    //{tipb::ScalarFuncSig::JsonKeys2ArgsSig, "cast"},
    //{tipb::ScalarFuncSig::JsonValidStringSig, "cast"},

    //{tipb::ScalarFuncSig::DateFormatSig, "cast"},
    //{tipb::ScalarFuncSig::DateLiteral, "cast"},
    //{tipb::ScalarFuncSig::DateDiff, "cast"},
    //{tipb::ScalarFuncSig::NullTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::TimeStringTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::DurationDurationTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::DurationDurationTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::StringTimeTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::StringDurationTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::StringStringTimeDiff, "cast"},
    //{tipb::ScalarFuncSig::TimeTimeTimeDiff, "cast"},

    //{tipb::ScalarFuncSig::Date, "cast"},
    //{tipb::ScalarFuncSig::Hour, "cast"},
    //{tipb::ScalarFuncSig::Minute, "cast"},
    //{tipb::ScalarFuncSig::Second, "cast"},
    //{tipb::ScalarFuncSig::MicroSecond, "cast"},
    //{tipb::ScalarFuncSig::Month, "cast"},
    //{tipb::ScalarFuncSig::MonthName, "cast"},

    //{tipb::ScalarFuncSig::NowWithArg, "cast"},
    //{tipb::ScalarFuncSig::NowWithoutArg, "cast"},

    //{tipb::ScalarFuncSig::DayName, "cast"},
    //{tipb::ScalarFuncSig::DayOfMonth, "cast"},
    //{tipb::ScalarFuncSig::DayOfWeek, "cast"},
    //{tipb::ScalarFuncSig::DayOfYear, "cast"},

    //{tipb::ScalarFuncSig::WeekWithMode, "cast"},
    //{tipb::ScalarFuncSig::WeekWithoutMode, "cast"},
    //{tipb::ScalarFuncSig::WeekDay, "cast"},
    //{tipb::ScalarFuncSig::WeekOfYear, "cast"},

    //{tipb::ScalarFuncSig::Year, "cast"},
    //{tipb::ScalarFuncSig::YearWeekWithMode, "cast"},
    //{tipb::ScalarFuncSig::YearWeekWithoutMode, "cast"},

    //{tipb::ScalarFuncSig::GetFormat, "cast"},
    //{tipb::ScalarFuncSig::SysDateWithFsp, "cast"},
    //{tipb::ScalarFuncSig::SysDateWithoutFsp, "cast"},
    //{tipb::ScalarFuncSig::CurrentDate, "cast"},
    //{tipb::ScalarFuncSig::CurrentTime0Arg, "cast"},
    //{tipb::ScalarFuncSig::CurrentTime1Arg, "cast"},

    //{tipb::ScalarFuncSig::Time, "cast"},
    //{tipb::ScalarFuncSig::TimeLiteral, "cast"},
    //{tipb::ScalarFuncSig::UTCDate, "cast"},
    //{tipb::ScalarFuncSig::UTCTimestampWithArg, "cast"},
    //{tipb::ScalarFuncSig::UTCTimestampWithoutArg, "cast"},

    //{tipb::ScalarFuncSig::AddDatetimeAndDuration, "cast"},
    //{tipb::ScalarFuncSig::AddDatetimeAndString, "cast"},
    //{tipb::ScalarFuncSig::AddTimeDateTimeNull, "cast"},
    //{tipb::ScalarFuncSig::AddStringAndDuration, "cast"},
    //{tipb::ScalarFuncSig::AddStringAndString, "cast"},
    //{tipb::ScalarFuncSig::AddTimeStringNull, "cast"},
    //{tipb::ScalarFuncSig::AddDurationAndDuration, "cast"},
    //{tipb::ScalarFuncSig::AddDurationAndString, "cast"},
    //{tipb::ScalarFuncSig::AddTimeDurationNull, "cast"},
    //{tipb::ScalarFuncSig::AddDateAndDuration, "cast"},
    //{tipb::ScalarFuncSig::AddDateAndString, "cast"},

    //{tipb::ScalarFuncSig::SubDateAndDuration, "cast"},
    //{tipb::ScalarFuncSig::SubDateAndString, "cast"},
    //{tipb::ScalarFuncSig::SubTimeDateTimeNull, "cast"},
    //{tipb::ScalarFuncSig::SubStringAndDuration, "cast"},
    //{tipb::ScalarFuncSig::SubStringAndString, "cast"},
    //{tipb::ScalarFuncSig::SubTimeStringNull, "cast"},
    //{tipb::ScalarFuncSig::SubDurationAndDuration, "cast"},
    //{tipb::ScalarFuncSig::SubDurationAndString, "cast"},
    //{tipb::ScalarFuncSig::SubDateAndDuration, "cast"},
    //{tipb::ScalarFuncSig::SubDateAndString, "cast"},

    //{tipb::ScalarFuncSig::UnixTimestampCurrent, "cast"},
    //{tipb::ScalarFuncSig::UnixTimestampInt, "cast"},
    //{tipb::ScalarFuncSig::UnixTimestampDec, "cast"},

    //{tipb::ScalarFuncSig::ConvertTz, "cast"},
    //{tipb::ScalarFuncSig::MakeDate, "cast"},
    //{tipb::ScalarFuncSig::MakeTime, "cast"},
    //{tipb::ScalarFuncSig::PeriodAdd, "cast"},
    //{tipb::ScalarFuncSig::PeriodDiff, "cast"},
    //{tipb::ScalarFuncSig::Quarter, "cast"},

    //{tipb::ScalarFuncSig::SecToTime, "cast"},
    //{tipb::ScalarFuncSig::TimeToSec, "cast"},
    //{tipb::ScalarFuncSig::TimestampAdd, "cast"},
    //{tipb::ScalarFuncSig::ToDays, "cast"},
    //{tipb::ScalarFuncSig::ToSeconds, "cast"},
    //{tipb::ScalarFuncSig::UTCTimeWithArg, "cast"},
    //{tipb::ScalarFuncSig::UTCTimestampWithoutArg, "cast"},
    //{tipb::ScalarFuncSig::Timestamp1Arg, "cast"},
    //{tipb::ScalarFuncSig::Timestamp2Args, "cast"},
    //{tipb::ScalarFuncSig::TimestampLiteral, "cast"},

    //{tipb::ScalarFuncSig::LastDay, "cast"},
    //{tipb::ScalarFuncSig::StrToDateDate, "cast"},
    //{tipb::ScalarFuncSig::StrToDateDatetime, "cast"},
    //{tipb::ScalarFuncSig::StrToDateDuration, "cast"},
    //{tipb::ScalarFuncSig::FromUnixTime1Arg, "cast"},
    //{tipb::ScalarFuncSig::FromUnixTime2Arg, "cast"},
    //{tipb::ScalarFuncSig::ExtractDatetime, "cast"},
    //{tipb::ScalarFuncSig::ExtractDuration, "cast"},

    //{tipb::ScalarFuncSig::AddDateStringString, "cast"},
    //{tipb::ScalarFuncSig::AddDateStringInt, "cast"},
    //{tipb::ScalarFuncSig::AddDateStringDecimal, "cast"},
    //{tipb::ScalarFuncSig::AddDateIntString, "cast"},
    //{tipb::ScalarFuncSig::AddDateIntInt, "cast"},
    //{tipb::ScalarFuncSig::AddDateDatetimeString, "cast"},
    //{tipb::ScalarFuncSig::AddDateDatetimeInt, "cast"},

    //{tipb::ScalarFuncSig::SubDateStringString, "cast"},
    //{tipb::ScalarFuncSig::SubDateStringInt, "cast"},
    //{tipb::ScalarFuncSig::SubDateStringDecimal, "cast"},
    //{tipb::ScalarFuncSig::SubDateIntString, "cast"},
    //{tipb::ScalarFuncSig::SubDateIntInt, "cast"},
    //{tipb::ScalarFuncSig::SubDateDatetimeString, "cast"},
    //{tipb::ScalarFuncSig::SubDateDatetimeInt, "cast"},

    //{tipb::ScalarFuncSig::FromDays, "cast"},
    //{tipb::ScalarFuncSig::TimeFormat, "cast"},
    //{tipb::ScalarFuncSig::TimestampDiff, "cast"},

    //{tipb::ScalarFuncSig::BitLength, "cast"},
    //{tipb::ScalarFuncSig::Bin, "cast"},
    //{tipb::ScalarFuncSig::ASCII, "cast"},
    //{tipb::ScalarFuncSig::Char, "cast"},
    // {tipb::ScalarFuncSig::CharLength, "lengthUTF8"},
    //{tipb::ScalarFuncSig::Concat, "cast"},
    //{tipb::ScalarFuncSig::ConcatWS, "cast"},
    //{tipb::ScalarFuncSig::Convert, "cast"},
    //{tipb::ScalarFuncSig::Elt, "cast"},
    //{tipb::ScalarFuncSig::ExportSet3Arg, "cast"},
    //{tipb::ScalarFuncSig::ExportSet4Arg, "cast"},
    //{tipb::ScalarFuncSig::ExportSet5Arg, "cast"},
    //{tipb::ScalarFuncSig::FieldInt, "cast"},
    //{tipb::ScalarFuncSig::FieldReal, "cast"},
    //{tipb::ScalarFuncSig::FieldString, "cast"},

    //{tipb::ScalarFuncSig::FindInSet, "cast"},
    //{tipb::ScalarFuncSig::Format, "cast"},
    //{tipb::ScalarFuncSig::FormatWithLocale, "cast"},
    //{tipb::ScalarFuncSig::FromBase64, "cast"},
    //{tipb::ScalarFuncSig::HexIntArg, "cast"},
    //{tipb::ScalarFuncSig::HexStrArg, "cast"},
    //{tipb::ScalarFuncSig::Insert, "cast"},
    //{tipb::ScalarFuncSig::InsertBinary, "cast"},
    //{tipb::ScalarFuncSig::Instr, "cast"},
    //{tipb::ScalarFuncSig::InstrBinary, "cast"},

    // {tipb::ScalarFuncSig::LTrim, "ltrim"},
    //{tipb::ScalarFuncSig::Left, "cast"},
    //{tipb::ScalarFuncSig::LeftBinary, "cast"},
    // {tipb::ScalarFuncSig::Length, "length"},
    //{tipb::ScalarFuncSig::Locate2Args, "cast"},
    //{tipb::ScalarFuncSig::Locate3Args, "cast"},
    //{tipb::ScalarFuncSig::LocateBinary2Args, "cast"},
    //{tipb::ScalarFuncSig::LocateBinary3Args, "cast"},

    // {tipb::ScalarFuncSig::Lower, "lower"},
    //{tipb::ScalarFuncSig::Lpad, "cast"},
    //{tipb::ScalarFuncSig::LpadBinary, "cast"},
    //{tipb::ScalarFuncSig::MakeSet, "cast"},
    //{tipb::ScalarFuncSig::OctInt, "cast"},
    //{tipb::ScalarFuncSig::OctString, "cast"},
    //{tipb::ScalarFuncSig::Ord, "cast"},
    //{tipb::ScalarFuncSig::Quote, "cast"},
    // {tipb::ScalarFuncSig::RTrim, "rtrim"},
    //{tipb::ScalarFuncSig::Repeat, "cast"},
    //{tipb::ScalarFuncSig::Replace, "cast"},
    //{tipb::ScalarFuncSig::Reverse, "cast"},
    //{tipb::ScalarFuncSig::ReverseBinary, "cast"},
    //{tipb::ScalarFuncSig::Right, "cast"},
    //{tipb::ScalarFuncSig::RightBinary, "cast"},
    //{tipb::ScalarFuncSig::Rpad, "cast"},
    //{tipb::ScalarFuncSig::RpadBinary, "cast"},
    //{tipb::ScalarFuncSig::Space, "cast"},
    //{tipb::ScalarFuncSig::Strcmp, "cast"},
    //{tipb::ScalarFuncSig::Substring2Args, "cast"},
    //{tipb::ScalarFuncSig::Substring3Args, "cast"},
    //{tipb::ScalarFuncSig::SubstringBinary2Args, "cast"},
    //{tipb::ScalarFuncSig::SubstringBinary3Args, "cast"},
    //{tipb::ScalarFuncSig::SubstringIndex, "cast"},

    //{tipb::ScalarFuncSig::ToBase64, "cast"},
    //{tipb::ScalarFuncSig::Trim1Arg, "cast"},
    //{tipb::ScalarFuncSig::Trim2Args, "cast"},
    //{tipb::ScalarFuncSig::Trim3Args, "cast"},
    //{tipb::ScalarFuncSig::UnHex, "cast"},
    // {tipb::ScalarFuncSig::Upper, "upper"},
};

} // namespace DM

} // namespace DB
