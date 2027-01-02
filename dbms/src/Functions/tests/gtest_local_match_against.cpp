// Copyright 2026 PingCAP, Inc.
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
#include <Flash/Coprocessor/DAGExpressionAnalyzer.h>
#include <Flash/Coprocessor/DAGUtils.h>
#include <Functions/FunctionsLocalMatchAgainst.h>
#include <Functions/LocalMatchAgainstTokenChars.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Collation/Collator.h>
#include <gtest/gtest.h>
#include <tipb/executor.pb.h>

#include <algorithm>
#include <array>
#include <future>
#include <random>
#include <unordered_map>

namespace DB::ErrorCodes
{
extern const int ILLEGAL_COLUMN;
}

namespace DB::tests
{
class TestLocalMatchAgainst : public DB::tests::FunctionTest
{
};

namespace
{
constexpr std::array<int32_t, 11> exact_route_collations{
    TiDB::ITiDBCollator::UTF8_GENERAL_CI,
    TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI,
    TiDB::ITiDBCollator::UTF8_UNICODE_CI,
    TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI,
    TiDB::ITiDBCollator::UTF8MB4_0900_AI_CI,
    TiDB::ITiDBCollator::UTF8MB4_BIN,
    TiDB::ITiDBCollator::UTF8_BIN,
    TiDB::ITiDBCollator::UTF8MB4_0900_BIN,
    TiDB::ITiDBCollator::BINARY,
    TiDB::ITiDBCollator::LATIN1_BIN,
    TiDB::ITiDBCollator::ASCII_BIN};

constexpr std::array<std::string_view, 35> builtin_stopwords{
    "a",    "about", "an",  "are",  "as",   "at",    "be",  "by",   "com",  "de",  "en",   "for",
    "from", "how",   "i",   "in",   "is",   "it",    "la",  "of",   "on",   "or",  "that", "the",
    "this", "to",    "was", "what", "when", "where", "who", "will", "with", "und", "www"};

// Count token comparisons rather than wall time, so a repeated full-column
// verification regression is deterministic even on a loaded CI host.
class CountingMatchCollator final : public TiDB::ITiDBCollator
{
public:
    explicit CountingMatchCollator(bool supported = true)
        : ITiDBCollator(UTF8MB4_BIN)
        , inner(getCollator(UTF8MB4_BIN))
    {
        collator_type = supported ? inner->getCollatorType() : CollatorType::MAX_;
    }

    int compare(const char * lhs, size_t lhs_size, const char * rhs, size_t rhs_size) const override
    {
        ++comparisons;
        return inner->compare(lhs, lhs_size, rhs, rhs_size);
    }
    StringRef convert(const char * s, size_t size, String & buffer, std::vector<size_t> * lens) const override
    {
        return inner->convert(s, size, buffer, lens);
    }
    StringRef sortKeyNoTrim(const char * s, size_t size, String & buffer) const override
    {
        return inner->sortKeyNoTrim(s, size, buffer);
    }
    StringRef sortKey(const char * s, size_t size, String & buffer) const override
    {
        return inner->sortKey(s, size, buffer);
    }
    size_t sortKeyReservedSpaceMultipler() const override { return inner->sortKeyReservedSpaceMultipler(); }
    bool isTrivialCollator() const override { return inner->isTrivialCollator(); }
    std::unique_ptr<IPattern> pattern() const override { return inner->pattern(); }

    mutable size_t comparisons = 0;

private:
    TiDB::TiDBCollatorPtr inner;
};

String serializeLocalMatchAgainstBooleanQuery(const tipb::LocalMatchAgainstBooleanQuery & query)
{
    auto encoded_query = query;
    if (encoded_query.version() == 0)
        encoded_query.set_version(2); // The tests exercise the currently supported Local MATCH semantic protocol.
    if (encoded_query.parser() == tipb::LocalMatchAgainstParser::LocalMatchAgainstParserInvalid)
        encoded_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserStandard);
    if (encoded_query.stopword_mode() == tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeInvalid)
        encoded_query.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin);
    if (encoded_query.stopword_collation().empty())
        encoded_query.set_stopword_collation("utf8mb4_bin");
    return encoded_query.SerializeAsString();
}

tipb::LocalMatchAgainstBooleanQuery makeRequiredLocalMatchQuery(
    const String & text,
    tipb::LocalMatchAgainstBooleanTermType term_type = tipb::LocalMatchAgainstBooleanTermWord)
{
    tipb::LocalMatchAgainstBooleanQuery query;
    query.set_innodb_ft_min_token_size(3);
    query.set_innodb_ft_max_token_size(84);
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(term_type);
    node->set_text(text);
    return query;
}

// Construct the wire expression directly: metadata belongs to Expr.val, not
// SQL children. ColumnRef offsets and signed collations use the real DAG path.
tipb::Expr makeLocalMatchDAGExpr(
    const String & search,
    const tipb::LocalMatchAgainstBooleanQuery & query,
    const NamesAndTypes & inputs,
    Int32 collation,
    bool null_search = false)
{
    tipb::Expr expr;
    expr.set_tp(tipb::ExprType::ScalarFunc);
    expr.set_sig(tipb::ScalarFuncSig::LocalMatchAgainstBoolean);
    expr.set_val(serializeLocalMatchAgainstBooleanQuery(query));
    auto * result_type = expr.mutable_field_type();
    result_type->set_tp(TiDB::TypeDouble);
    result_type->set_collate(-collation);
    const bool nullable = null_search
        || std::any_of(inputs.begin(), inputs.end(), [](const auto & input) { return input.type->isNullable(); });
    result_type->set_flag(nullable ? 0 : TiDB::ColumnFlagNotNull);
    auto search_expr = null_search ? constructNULLLiteralTiExpr() : constructStringLiteralTiExpr(search);
    search_expr.mutable_field_type()->set_collate(-collation);
    *expr.add_children() = std::move(search_expr);
    for (size_t i = 0; i < inputs.size(); ++i)
    {
        auto column = constructInt64LiteralTiExpr(static_cast<Int64>(i));
        column.set_tp(tipb::ExprType::ColumnRef);
        column.mutable_field_type()->set_tp(TiDB::TypeString);
        column.mutable_field_type()->set_flag(inputs[i].type->isNullable() ? 0 : TiDB::ColumnFlagNotNull);
        column.mutable_field_type()->set_collate(-collation);
        *expr.add_children() = std::move(column);
    }
    return expr;
}

std::pair<ExpressionActionsPtr, Names> buildLocalMatchDAGActions(
    Context & context,
    const NamesAndTypes & inputs,
    const std::vector<tipb::Expr> & expressions)
{
    DAGExpressionAnalyzer analyzer(inputs, context);
    ExpressionActionsChain chain;
    auto & step = analyzer.initAndGetLastStep(chain);
    Names results;
    for (const auto & expr : expressions)
    {
        results.push_back(analyzer.getActions(expr, step.actions));
        step.required_output.push_back(results.back());
    }
    chain.finalize();
    return {step.actions, results};
}
} // namespace

TEST_F(TestLocalMatchAgainst, MatchBooleanDAGCollationAndMultiColumn)
try
{
    const ColumnsWithTypeAndName columns{
        createColumn<Nullable<String>>({"CAFE", {}, "cafe", "cafeteria", {}, "cafe"}, "title"),
        createColumn<Nullable<String>>({"", "café", "mysql", "", {}, "MYSQL"}, "body")};
    const NamesAndTypes inputs{{"title", columns[0].type}, {"body", columns[1].type}};
    for (const auto * collation :
         {"utf8mb4_bin", "utf8mb4_0900_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"})
    {
        const auto collator = TiDB::ITiDBCollator::getCollator(collation);
        ASSERT_NE(collator, nullptr);
        const bool binary = std::string_view(collation).ends_with("_bin");
        for (const bool prefix : {false, true})
        {
            SCOPED_TRACE(fmt::format("collation={} prefix={}", collation, prefix));
            auto query = makeRequiredLocalMatchQuery(
                prefix ? "caf" : "cafe",
                prefix ? tipb::LocalMatchAgainstBooleanTermPrefix : tipb::LocalMatchAgainstBooleanTermWord);
            auto * prohibited = query.add_nodes();
            prohibited->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
            prohibited->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            prohibited->set_text("mysql");
            const auto expr = makeLocalMatchDAGExpr(
                prefix ? "+caf* -mysql" : "+cafe -mysql",
                query,
                inputs,
                collator->getCollatorId());
            ASSERT_EQ(expr.children_size(), 3); // Query + two MATCH columns; no metadata SQL child.
            const auto [actions, names] = buildLocalMatchDAGActions(*context, inputs, {expr});
            Block block(columns);
            actions->execute(block);
            const auto expected = prefix
                ? (binary ? createColumn<Nullable<Float64>>({0, 1, 0, 1, 0, 1})
                          : createColumn<Nullable<Float64>>({1, 1, 0, 1, 0, 0}))
                : (binary ? createColumn<Nullable<Float64>>({0, 0, 0, 0, 0, 1})
                          : createColumn<Nullable<Float64>>({1, 1, 0, 0, 0, 0}));
            ASSERT_COLUMN_EQ(expected, block.getByName(names[0]));
        }
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanDAGMetadataIsolation)
try
{
    const auto documents
        = createColumn<String>({"the", "the 中文", "中文", "中文词", "中文测试", "", "中 文", "foo", "thé"}, "body");
    const NamesAndTypes inputs{{"body", documents.type}};
    const auto binary = TiDB::ITiDBCollator::UTF8MB4_BIN;
    std::vector<tipb::Expr> expressions;
    ColumnsWithTypeAndName expected;
    const auto append = [&](const String & search,
                            const tipb::LocalMatchAgainstBooleanQuery & query,
                            Int32 collation,
                            const ColumnWithTypeAndName & result) {
        expressions.push_back(makeLocalMatchDAGExpr(search, query, inputs, collation));
        expected.push_back(result);
    };
    auto query = makeRequiredLocalMatchQuery("the");
    append("+the", query, binary, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 0, 0}));
    query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
    append("+the", query, binary, createColumn<Float64>({1, 1, 0, 0, 0, 0, 0, 0, 0}));

    query = makeRequiredLocalMatchQuery("中文");
    query.set_parser(tipb::LocalMatchAgainstParserNgram);
    query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
    query.set_ngram_token_size(2);
    append("+中文", query, binary, createColumn<Float64>({0, 1, 1, 1, 1, 0, 0, 0, 0}));
    query.set_ngram_token_size(3);
    append("+中文", query, binary, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 0, 0}));

    query = makeRequiredLocalMatchQuery("foo");
    append("+foo", query, binary, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 1, 0}));
    query.set_innodb_ft_min_token_size(4);
    append("+foo", query, binary, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 0, 0}));

    query = makeRequiredLocalMatchQuery("thé");
    query.set_stopword_collation("utf8mb4_bin");
    append("+thé", query, TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 0, 1}));
    query.set_stopword_collation("utf8mb4_general_ci");
    append("+thé", query, TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI, createColumn<Float64>({0, 0, 0, 0, 0, 0, 0, 0, 0}));

    const auto [actions, names] = buildLocalMatchDAGActions(*context, inputs, expressions);
    ASSERT_EQ(names.size(), expected.size());
    for (size_t i = 0; i < names.size(); i += 2)
        ASSERT_NE(names[i], names[i + 1]) << "Different metadata must not alias the same action";
    Block block({documents});
    actions->execute(block);
    for (size_t i = 0; i < names.size(); ++i)
    {
        SCOPED_TRACE(i);
        ASSERT_COLUMN_EQ(expected[i], block.getByName(names[i]));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanDAGReusesActionsAcrossBlocks)
try
{
    struct BlockCase
    {
        ColumnsWithTypeAndName columns;
        ColumnWithTypeAndName expected;
    };
    for (const bool ngram : {false, true})
    {
        SCOPED_TRACE(ngram);
        auto query = makeRequiredLocalMatchQuery(
            ngram ? "中文测试" : "quick the fox",
            tipb::LocalMatchAgainstBooleanTermPhrase);
        if (ngram)
        {
            query.set_parser(tipb::LocalMatchAgainstParserNgram);
            query.set_ngram_token_size(2);
            query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        }
        auto * prohibited = query.add_nodes();
        prohibited->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
        prohibited->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        prohibited->set_text("mysql");
        const auto first = ngram
            ? BlockCase{{createColumn<Nullable<String>>({"中文测试", "中文", "中文测试", "", {}}, "title"), createColumn<Nullable<String>>({{}, "测试", "mysql", "中文测试", {}}, "body")}, createColumn<Nullable<Float64>>({1, 0, 0, 1, 0})}
            : BlockCase{
                {createColumn<Nullable<String>>(
                     {"QUICK the fox", "quick the fox", "quick", {}, "quick the fox"},
                     "title"),
                 createColumn<Nullable<String>>({{}, "mysql", "the fox", {}, "MYSQL"}, "body")},
                createColumn<Nullable<Float64>>({1, 0, 0, 0, 0})};
        const auto second = ngram
            ? BlockCase{{createColumn<Nullable<String>>({"中文 test", {}, "中文测试", "中 文测试"}, "title"), createColumn<Nullable<String>>({"", {}, "", "中文测试"}, "body")}, createColumn<Nullable<Float64>>({0, 0, 1, 1})}
            : BlockCase{
                {createColumn<Nullable<String>>(
                     {"slow the fox", "quick the fox", {}, "quick fox", "quick the fox"},
                     "title"),
                 createColumn<Nullable<String>>({"", {}, "quick the fox", "", {}}, "body")},
                createColumn<Nullable<Float64>>({0, 1, 1, 0, 1})};
        const BlockCase nulls{
            {createColumn<Nullable<String>>({{}, {}}, "title"), createColumn<Nullable<String>>({{}, {}}, "body")},
            createColumn<Nullable<Float64>>({0, 0})};
        const BlockCase empty{
            {createColumn<Nullable<String>>({}, "title"), createColumn<Nullable<String>>({}, "body")},
            createColumn<Nullable<Float64>>({})};
        const NamesAndTypes inputs{{"title", first.columns[0].type}, {"body", first.columns[1].type}};
        const auto expr = makeLocalMatchDAGExpr(
            ngram ? "+\"中文测试\" -mysql" : "+\"quick the fox\" -mysql",
            query,
            inputs,
            TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
        const auto [actions, names] = buildLocalMatchDAGActions(*context, inputs, {expr});
        // The same compiled actions/function sees changing row counts, empty
        // input, and old input again. No previous result or NULL map may leak.
        for (size_t pass = 0; pass < 2; ++pass)
            for (const auto * batch : {&first, &second, &nulls, &empty, &first})
            {
                SCOPED_TRACE(fmt::format("pass={} rows={}", pass, batch->expected.column->size()));
                Block block(batch->columns);
                actions->execute(block);
                ASSERT_COLUMN_EQ(batch->expected, block.getByName(names[0]));
            }
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanDAGColumnWrappersAndEmptyBlocks)
try
{
    struct ColumnCase
    {
        ColumnWithTypeAndName document;
        ColumnWithTypeAndName expected;
    };
    const std::vector<ColumnCase> cases{
        {createColumn<String>({"quick", "", "quick fox", "slow"}, "body"), createColumn<Float64>({1, 0, 1, 0})},
        {createColumn<Nullable<String>>({"quick", {}, "", "slow"}, "body"),
         createColumn<Nullable<Float64>>({1, 0, 0, 0})},
        {createColumn<Nullable<String>>({{}, {}, {}, {}}, "body"), createColumn<Nullable<Float64>>({0, 0, 0, 0})},
        {createConstColumn<String>(4, "quick", "body"), createColumn<Float64>({1, 1, 1, 1})},
        {createConstColumn<Nullable<String>>(4, "quick", "body"), createColumn<Nullable<Float64>>({1, 1, 1, 1})},
        {createConstColumn<Nullable<String>>(4, {}, "body"), createColumn<Nullable<Float64>>({0, 0, 0, 0})},
        {createConstColumn<String>(4, "", "body"), createColumn<Float64>({0, 0, 0, 0})}};
    const auto query = makeRequiredLocalMatchQuery("quick");
    for (size_t i = 0; i < cases.size(); ++i)
        for (const bool null_search : {false, true})
        {
            SCOPED_TRACE(fmt::format("case={} null_search={}", i, null_search));
            const auto & column_case = cases[i];
            const NamesAndTypes inputs{{"body", column_case.document.type}};
            const auto expr
                = makeLocalMatchDAGExpr("+quick", query, inputs, TiDB::ITiDBCollator::UTF8MB4_BIN, null_search);
            ASSERT_EQ(expr.children(0).field_type().tp(), null_search ? TiDB::TypeNull : TiDB::TypeString);
            const auto [actions, names] = buildLocalMatchDAGActions(*context, inputs, {expr});
            const auto expected = null_search ? createColumn<Nullable<Float64>>({0, 0, 0, 0}) : column_case.expected;
            for (const size_t rows : {4U, 0U, 4U})
            {
                SCOPED_TRACE(rows);
                auto document = column_case.document;
                document.column = document.column->cloneResized(rows);
                auto expected_rows = expected;
                expected_rows.column = expected_rows.column->cloneResized(rows);
                Block block({document});
                actions->execute(block);
                ASSERT_COLUMN_EQ(expected_rows, block.getByName(names[0]));
            }
        }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanMultiColumnNullable)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required->set_text("quick");

    const String metadata = serializeLocalMatchAgainstBooleanQuery(boolean_query);
    ASSERT_COLUMN_EQ(
        createColumn<Nullable<Float64>>({1, 1, 0, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(4, "+quick"),
             createColumn<Nullable<String>>({{}, "quick fox", {}, "slow fox"}),
             createColumn<Nullable<String>>({"quick fox", {}, "slow fox", {}}),
             createConstColumn<String>(4, metadata)},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, FilteredPhraseVerificationComparisonGrowth)
try
{
    tipb::LocalMatchAgainstBooleanQuery query;
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    node->set_text("foo a bar");
    size_t small_comparisons = 0;
    for (const size_t repeats : {32, 256})
    {
        String document;
        for (size_t i = 0; i < repeats; ++i)
            document += "foo x bar ";
        CountingMatchCollator collator;
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({0}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(1, "+\"foo a bar\""),
                 createColumn<String>({document}),
                 createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))},
                &collator,
                true));
        if (repeats == 32)
            small_comparisons = collator.comparisons;
        else
        {
            EXPECT_GT(small_comparisons, 0);
            // Eight times the input may add proportional token work, not
            // 64 times the work from rechecking every failed anchor.
            EXPECT_LE(collator.comparisons, small_comparisons * 12);
        }
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, FilteredPhraseVerificationCacheScope)
try
{
    String miss;
    for (size_t i = 0; i < 64; ++i)
        miss += "foo x bar ";
    for (const auto occur :
         {tipb::LocalMatchAgainstBooleanOccurMust,
          tipb::LocalMatchAgainstBooleanOccurShould,
          tipb::LocalMatchAgainstBooleanOccurMustNot})
    {
        tipb::LocalMatchAgainstBooleanQuery query;
        if (occur != tipb::LocalMatchAgainstBooleanOccurShould)
        {
            auto * anchor = query.add_nodes();
            anchor->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
            anchor->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            anchor->set_text("foo");
        }
        auto * phrase = query.add_nodes();
        phrase->set_occur(occur);
        phrase->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
        phrase->set_text("foo a bar");
        const Float64 hit = occur == tipb::LocalMatchAgainstBooleanOccurMustNot ? 0 : 1;
        const Float64 no_phrase = occur == tipb::LocalMatchAgainstBooleanOccurMustNot ? 1 : 0;
        ASSERT_COLUMN_EQ(
            createColumn<Nullable<Float64>>({hit, hit, no_phrase, hit, no_phrase}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(5, "foo \"foo a bar\""),
                 createColumn<Nullable<String>>({miss, "foo a bar", miss, {}, miss}),
                 createColumn<Nullable<String>>({"foo a bar", miss, {}, "foo a bar", miss}),
                 createConstColumn<String>(5, serializeLocalMatchAgainstBooleanQuery(query))},
                nullptr,
                true));
    }

    tipb::LocalMatchAgainstBooleanQuery query;
    auto * required = query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    required->set_text("foo x bar");
    auto * excluded = query.add_nodes();
    excluded->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    excluded->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    excluded->set_text("foo a bar");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0, 1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(3, "+\"foo x bar\" -\"foo a bar\""),
             createColumn<String>({miss, "foo x bar foo a bar", miss}),
             createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))},
            nullptr,
            true));

    // NGRAM size 3 removes "the" but retains "foo" and "zoo".
    // STANDARD exercises the same cache with a filtered stopword.
    for (const bool ngram : {false, true})
    {
        tipb::LocalMatchAgainstBooleanQuery filtered;
        filtered.set_parser(ngram ? tipb::LocalMatchAgainstParserNgram : tipb::LocalMatchAgainstParserStandard);
        filtered.set_ngram_token_size(3);
        auto * node = filtered.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
        node->set_text("foo the zoo");
        String repetitive_miss;
        for (size_t i = 0; i < 64; ++i)
            repetitive_miss += "foo xyz zoo ";
        ASSERT_COLUMN_EQ(
            createColumn<Nullable<Float64>>({1, 1, 0, 1}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(4, "+\"foo the zoo\""),
                 createColumn<Nullable<String>>({repetitive_miss, "foo the zoo", repetitive_miss, {}}),
                 createColumn<Nullable<String>>({"foo the zoo", repetitive_miss, {}, "foo the zoo"}),
                 createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(filtered))},
                nullptr,
                true));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanMySQLCharacterBoundaries)
try
{
    tipb::LocalMatchAgainstBooleanQuery query;
    query.set_parser(tipb::LocalMatchAgainstParserNgram);
    query.set_ngram_token_size(2);
    query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermPrefix);
    node->set_text("a");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 1, 1, 1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(6, "+a*"),
             createColumn<String>({"a,b", "a，b", "a🙃b", "a𞤀b", "a𝟙b", String("ab") + char(0xff) + "cd"}),
             createConstColumn<String>(6, serializeLocalMatchAgainstBooleanQuery(query))},
            nullptr,
            true));

    query.set_parser(tipb::LocalMatchAgainstParserStandard);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    node->set_text("foo");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(4, "+foo"),
             createColumn<String>({"foo𞤀bar", "foo𝟙bar", "foo🙃bar", "foobar"}),
             createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(query))},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanFilteredPhraseVerification)
try
{
    for (const bool ngram : {false, true})
        for (const bool stopwords : {false, true})
        {
            tipb::LocalMatchAgainstBooleanQuery query;
            query.set_parser(ngram ? tipb::LocalMatchAgainstParserNgram : tipb::LocalMatchAgainstParserStandard);
            query.set_ngram_token_size(2);
            query.set_stopword_mode(
                stopwords ? tipb::LocalMatchAgainstStopwordModeBuiltin : tipb::LocalMatchAgainstStopwordModeDisabled);
            auto * node = query.add_nodes();
            node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
            node->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
            node->set_text("quick x fox");
            ASSERT_COLUMN_EQ(
                createColumn<Float64>({ngram ? 0.0 : 1.0, 0, 0}),
                executeFunction(
                    "local_match_against_boolean",
                    {createConstColumn<String>(3, "+\"quick x fox\""),
                     createColumn<String>({"quick x fox", "quick the fox", "quick xx fox"}),
                     createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))},
                    nullptr,
                    true));
            node->set_text("foo bar");
            ASSERT_COLUMN_EQ(
                createColumn<Float64>({1, 1, ngram ? 0.0 : 1.0, ngram ? 0.0 : 1.0, 0}),
                executeFunction(
                    "local_match_against_boolean",
                    {createConstColumn<String>(5, "+\"foo bar\""),
                     createColumn<String>({"foo bar", "foo,bar", "foo，bar", "foo🙃bar", "foobar"}),
                     createConstColumn<String>(5, serializeLocalMatchAgainstBooleanQuery(query))},
                    nullptr,
                    true));
        }

    tipb::LocalMatchAgainstBooleanQuery query;
    query.set_parser(tipb::LocalMatchAgainstParserNgram);
    query.set_ngram_token_size(3);
    query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeBuiltin);
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    for (const String & text : {String("quick the fox"), String("quick a fox")})
    {
        node->set_text(text);
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({1, 1, 1}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(3, text),
                 createColumn<String>({"quick fox", "quick x fox", "fox quick"}),
                 createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))},
                nullptr,
                true));
    }
    for (const String & text : {String("foo a zoo"), String("foo zoo")})
    {
        node->set_text(text);
        const Float64 expected = text == "foo zoo" ? 1.0 : 0.0;
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({expected, expected, expected, 0}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(4, text),
                 createColumn<String>({"foo zoo", "foo a zoo", "foo x zoo", "zoo foo"}),
                 createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(query))},
                nullptr,
                true));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanFilteredRequiredClause)
try
{
    for (const bool ngram : {false, true})
        for (const String & term : {String("the"), String("x")})
        {
            tipb::LocalMatchAgainstBooleanQuery query;
            query.set_parser(ngram ? tipb::LocalMatchAgainstParserNgram : tipb::LocalMatchAgainstParserStandard);
            query.set_ngram_token_size(3);
            auto * required = query.add_nodes();
            required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
            required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            required->set_text(term);
            auto * optional = query.add_nodes();
            optional->set_occur(tipb::LocalMatchAgainstBooleanOccurShould);
            optional->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            optional->set_text("quick");
            const auto columns = ColumnsWithTypeAndName{
                createConstColumn<String>(3, "+" + term + " quick"),
                createColumn<Nullable<String>>({"the x quick", String(4096, 'x'), {}}),
                createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))};
            ASSERT_COLUMN_EQ(
                createColumn<Nullable<Float64>>({0, 0, 0}),
                executeFunction("local_match_against_boolean", columns, nullptr, true));

            // NULL AGAINST is an empty search even for an impossible query.
            auto null_search = columns;
            null_search[0] = createConstColumn<Nullable<String>>(3, {});
            ASSERT_COLUMN_EQ(
                createColumn<Nullable<Float64>>({0, 0, 0}),
                executeFunction("local_match_against_boolean", null_search, nullptr, true));

            // Envelope validation must still reject an unknown version.
            query.set_version(999);
            EXPECT_THROW(
                executeFunction(
                    "local_match_against_boolean",
                    {columns[0],
                     columns[1],
                     createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))},
                    nullptr,
                    true),
                Exception);
        }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanProtocolQuery)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required->set_text("quick");
    auto * prohibited = boolean_query.add_nodes();
    prohibited->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    prohibited->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    prohibited->set_text("slow");

    const String metadata = serializeLocalMatchAgainstBooleanQuery(boolean_query);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(3, "+quick -slow"),
             createColumn<String>({"quick brown", "slow fox", "brown fox"}),
             createConstColumn<String>(3, metadata)},
            nullptr,
            true));

    tipb::LocalMatchAgainstBooleanQuery prohibited_query;
    auto * prohibited_only = prohibited_query.add_nodes();
    prohibited_only->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    prohibited_only->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    prohibited_only->set_text("slow");
    const String prohibited_metadata = serializeLocalMatchAgainstBooleanQuery(prohibited_query);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 0, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(3, "-slow"),
             createColumn<String>({"quick brown", "slow fox", "brown fox"}),
             createConstColumn<String>(3, prohibited_metadata)},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanPhrasePositionsWithStopwordGaps)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    required->set_text("quick the fox");

    const String metadata = serializeLocalMatchAgainstBooleanQuery(boolean_query);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0, 0, 1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(4, "+\"quick the fox\""),
             createColumn<String>({"quick the fox", "quick fox", "quick slow the fox", "quick the fox quick the fox"}),
             createConstColumn<String>(4, metadata)},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanConstantDocumentColumn)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required->set_text("quick");

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(3, "+quick"),
             createConstColumn<String>(3, "quick fox"),
             createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(boolean_query))},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanMultiColumnStateAndPhraseBoundary)
try
{
    const auto make_query = [](tipb::LocalMatchAgainstBooleanTermType term_type) {
        tipb::LocalMatchAgainstBooleanQuery boolean_query;
        auto * required = boolean_query.add_nodes();
        required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        required->set_term_type(term_type);
        required->set_text("quick fox");
        return serializeLocalMatchAgainstBooleanQuery(boolean_query);
    };

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+quick +fox"),
             createColumn<String>({"quick", "quick"}),
             createColumn<String>({"fox", "slow"}),
             createConstColumn<String>(2, make_query(tipb::LocalMatchAgainstBooleanTermWord))},
            nullptr,
            true));

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+\"quick fox\""),
             createColumn<String>({"quick", "quick fox"}),
             createColumn<String>({"fox", "slow"}),
             createConstColumn<String>(2, make_query(tipb::LocalMatchAgainstBooleanTermPhrase))},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanDecidesPositiveMatchEarly)
try
{
    tipb::LocalMatchAgainstBooleanQuery required_query;
    auto * required_quick = required_query.add_nodes();
    required_quick->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required_quick->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required_quick->set_text("quick");
    auto * required_fox = required_query.add_nodes();
    required_fox->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required_fox->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required_fox->set_text("fox");

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+quick +fox"),
             createColumn<String>({"quick", "quick"}),
             createColumn<String>({"fox", "quiet"}),
             createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(required_query))},
            nullptr,
            true));

    tipb::LocalMatchAgainstBooleanQuery optional_query;
    auto * optional_quick = optional_query.add_nodes();
    optional_quick->set_occur(tipb::LocalMatchAgainstBooleanOccurShould);
    optional_quick->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    optional_quick->set_text("quick");
    auto * optional_fox = optional_query.add_nodes();
    optional_fox->set_occur(tipb::LocalMatchAgainstBooleanOccurShould);
    optional_fox->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    optional_fox->set_text("fox");

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "quick fox"),
             createColumn<String>({"quick", "quiet"}),
             createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(optional_query))},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanStillChecksProhibitedTermsAfterPositiveMatch)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    auto * required_quick = boolean_query.add_nodes();
    required_quick->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required_quick->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required_quick->set_text("quick");
    auto * required_fox = boolean_query.add_nodes();
    required_fox->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required_fox->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required_fox->set_text("fox");
    auto * prohibited_slow = boolean_query.add_nodes();
    prohibited_slow->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    prohibited_slow->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    prohibited_slow->set_text("slow");

    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(3, "+quick +fox -slow"),
             createColumn<String>({"quick", "quick", "quick"}),
             createColumn<String>({"fox", "fox", "quiet"}),
             createColumn<String>({"calm", "slow", "slow"}),
             createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(boolean_query))},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanRejectsInvalidProtocol)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    boolean_query.set_version(1); // Version 1 must not be silently reinterpreted as version 2.
    boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserStandard);
    boolean_query.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin);
    boolean_query.set_stopword_collation("utf8mb4_bin");
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required->set_text("quick");

    ASSERT_THROW(
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+quick"),
             createColumn<String>({"quick brown"}),
             createConstColumn<String>(1, boolean_query.SerializeAsString())},
            nullptr,
            true),
        Exception);

    boolean_query.set_version(2);
    boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserInvalid);
    ASSERT_THROW(
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+quick"),
             createColumn<String>({"quick brown"}),
             createConstColumn<String>(1, boolean_query.SerializeAsString())},
            nullptr,
            true),
        Exception);

    boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserStandard);
    boolean_query.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeInvalid);
    ASSERT_THROW(
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+quick"),
             createColumn<String>({"quick brown"}),
             createConstColumn<String>(1, boolean_query.SerializeAsString())},
            nullptr,
            true),
        Exception);
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanRejectsInvalidNodeEnums)
try
{
    enum class InvalidEnumEncoding
    {
        Missing,
        Invalid,
        Unknown,
    };
    for (const bool invalid_occur : {false, true})
        for (const auto encoding :
             {InvalidEnumEncoding::Missing, InvalidEnumEncoding::Invalid, InvalidEnumEncoding::Unknown})
        {
            auto query = makeRequiredLocalMatchQuery("quick");
            query.set_version(2);
            query.set_parser(tipb::LocalMatchAgainstParserStandard);
            query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
            // Put the malformed node after a valid one: all nodes must be checked.
            auto * node = query.add_nodes();
            node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
            node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            node->set_text("fox");
            if (invalid_occur)
            {
                node->clear_occur();
                if (encoding == InvalidEnumEncoding::Invalid)
                    node->set_occur(tipb::LocalMatchAgainstBooleanOccurInvalid);
            }
            else
            {
                node->clear_term_type();
                if (encoding == InvalidEnumEncoding::Invalid)
                    node->set_term_type(tipb::LocalMatchAgainstBooleanTermInvalid);
            }
            // Encode unknown values on the wire; generated enum setters may
            // assert rather than allow an out-of-range value in debug builds.
            if (encoding == InvalidEnumEncoding::Unknown)
                ASSERT_TRUE(node->MergeFromString(invalid_occur ? "\x08\x7f" : "\x10\x7f"));

            for (const bool empty_analyzer : {false, true})
                for (const bool null_search : {false, true})
                {
                    SCOPED_TRACE(fmt::format(
                        "invalid_occur={} encoding={} empty_analyzer={} null_search={}",
                        invalid_occur,
                        static_cast<int>(encoding),
                        empty_analyzer,
                        null_search));
                    query.set_innodb_ft_max_token_size(empty_analyzer ? 0 : 84);
                    auto search = createConstColumn<String>(1, "+quick");
                    if (null_search)
                        search = createOnlyNullColumnConst(1);
                    try
                    {
                        executeFunction(
                            "local_match_against_boolean",
                            {search,
                             createColumn<String>({"quick fox"}),
                             createConstColumn<String>(1, query.SerializeAsString())},
                            nullptr,
                            true);
                        FAIL() << "Invalid Local MATCH node metadata must be rejected";
                    }
                    catch (const Exception & error)
                    {
                        ASSERT_EQ(ErrorCodes::ILLEGAL_COLUMN, error.code());
                    }
                }
        }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanStandardAnalyzerProtocolSettings)
try
{
    const auto make_metadata = [](const String & term,
                                  UInt32 min_token_size,
                                  UInt32 max_token_size,
                                  bool enable_stopword,
                                  const String & stopword_collation) {
        tipb::LocalMatchAgainstBooleanQuery boolean_query;
        boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserStandard);
        boolean_query.set_stopword_collation(stopword_collation);
        boolean_query.set_innodb_ft_min_token_size(min_token_size);
        boolean_query.set_innodb_ft_max_token_size(max_token_size);
        boolean_query.set_stopword_mode(
            enable_stopword ? tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin
                            : tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeDisabled);
        auto * required = boolean_query.add_nodes();
        required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        required->set_text(term);
        return serializeLocalMatchAgainstBooleanQuery(boolean_query);
    };

    const auto short_term_metadata = make_metadata("go", 1, 84, true, "utf8mb4_bin");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+go"),
             createColumn<String>({"go", "good"}),
             createConstColumn<String>(2, short_term_metadata)},
            nullptr,
            true));

    const auto stopword_metadata = make_metadata("the", 1, 84, false, "utf8mb4_bin");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+the"),
             createColumn<String>({"the", "there"}),
             createConstColumn<String>(2, stopword_metadata)},
            nullptr,
            true));

    const auto collated_stopword_metadata = make_metadata("thé", 3, 84, true, "utf8mb4_general_ci");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+thé"),
             createColumn<String>({"thé"}),
             createConstColumn<String>(1, collated_stopword_metadata)},
            TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI),
            true));

    const auto binary_server_metadata = make_metadata("The", 3, 84, true, "utf8mb4_bin");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+The"),
             createColumn<String>({"The"}),
             createConstColumn<String>(1, binary_server_metadata)},
            TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI),
            true));

    const auto max_size_metadata = make_metadata("extraordinary", 1, 10, false, "utf8mb4_bin");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+extraordinary"),
             createColumn<String>({"extraordinary"}),
             createConstColumn<String>(1, max_size_metadata)},
            nullptr,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, AnalyzerDefaultsAndResultFinalization)
try
{
    struct ConfigCase
    {
        UInt32 min_size;
        UInt32 max_size;
        InferredDataVector<Float64> expected;
    };
    for (const auto & config :
         {ConfigCase{0, 0, {1, 0, 0, 0}}, ConfigCase{0, 4, {0, 1, 0, 0}}, ConfigCase{5, 4, {0, 0, 0, 0}}})
    {
        SCOPED_TRACE(fmt::format("min={} max={}", config.min_size, config.max_size));
        tipb::LocalMatchAgainstBooleanQuery query;
        query.set_innodb_ft_min_token_size(config.min_size);
        query.set_innodb_ft_max_token_size(config.max_size);
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        for (const auto * term : {"quick", "a"})
        {
            auto * node = query.add_nodes();
            node->set_occur(tipb::LocalMatchAgainstBooleanOccurShould);
            node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            node->set_text(term);
        }
        const auto metadata = createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(query));
        ASSERT_COLUMN_EQ(
            createColumn<Float64>(config.expected),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(4, "quick a"), createColumn<String>({"quick", "a", "", "none"}), metadata},
                nullptr,
                true));
        InferredDataVector<Nullable<Float64>> nullable_expected;
        for (auto value : config.expected)
            nullable_expected.emplace_back(value);
        ASSERT_COLUMN_EQ(
            createColumn<Nullable<Float64>>(nullable_expected),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(4, "quick a"),
                 createColumn<Nullable<String>>({"quick", "a", {}, ""}),
                 metadata},
                nullptr,
                true));
        // NULL search must still bypass analyzer setup and return non-NULL
        // zeros, even when that setup would reject the stopword collation.
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeBuiltin);
        query.set_stopword_collation("unsupported_stopword_collation");
        ASSERT_COLUMN_EQ(
            createColumn<Nullable<Float64>>({0, 0, 0, 0}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<Nullable<String>>(4, {}),
                 createColumn<String>({"quick", "a", "", "none"}),
                 createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(query))},
                nullptr,
                true));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanNgramProtocolQuery)
try
{
    tipb::LocalMatchAgainstBooleanQuery boolean_query;
    boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
    boolean_query.set_ngram_token_size(2);
    auto * required = boolean_query.add_nodes();
    required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    required->set_text("数据库");
    auto * prohibited = boolean_query.add_nodes();
    prohibited->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    prohibited->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    prohibited->set_text("mysql");

    const String metadata = serializeLocalMatchAgainstBooleanQuery(boolean_query);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0, 1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(4, "+数据库 -mysql"),
             createColumn<String>({"数据库系统", "MySQL 数据库", "数据库", "数据科学"}),
             createConstColumn<String>(4, metadata)},
            nullptr,
            true));

    const auto ci_collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    tipb::LocalMatchAgainstBooleanQuery case_query;
    case_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
    case_query.set_ngram_token_size(2);
    auto * case_term = case_query.add_nodes();
    case_term->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    case_term->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    case_term->set_text("mysql");
    const String case_metadata = serializeLocalMatchAgainstBooleanQuery(case_query);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+mysql"),
             createColumn<String>({"MySQL", "PostgreSQL"}),
             createConstColumn<String>(2, case_metadata)},
            ci_collator,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanNgramShortWordsByCollation)
try
{
    const String separator = "\u2063";
    const String wrapped_four = separator + "4" + separator;
    const String wrapped_twelve = separator + "12" + separator;
    const auto documents = createColumn<String>(
        {wrapped_four,
         separator + "45" + separator,
         separator + "14" + separator,
         "4",
         "45",
         wrapped_twelve,
         separator + "123" + separator},
        "body");
    const NamesAndTypes inputs{{"body", documents.type}};

    for (const auto * collation : {"utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"})
    {
        const auto collator = TiDB::ITiDBCollator::getCollator(collation);
        ASSERT_NE(nullptr, collator);
        SCOPED_TRACE(collation);
        const std::string_view name = collation;
        const bool matches_short_word = name == "utf8mb4_unicode_ci" || name == "utf8mb4_0900_ai_ci";

        auto query = makeRequiredLocalMatchQuery("4");
        query.set_version(2);
        query.set_parser(tipb::LocalMatchAgainstParserNgram);
        query.set_ngram_token_size(2);
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        std::vector<tipb::Expr> expressions;
        expressions.push_back(makeLocalMatchDAGExpr("+4", query, inputs, collator->getCollatorId()));
        auto * term = query.mutable_nodes(0);
        term->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
        expressions.push_back(makeLocalMatchDAGExpr("\"4\"", query, inputs, collator->getCollatorId()));
        expressions.push_back(
            makeLocalMatchDAGExpr("\"" + wrapped_four + "\"", query, inputs, collator->getCollatorId()));
        term->set_text("12");
        expressions.push_back(
            makeLocalMatchDAGExpr("\"" + wrapped_twelve + "\"", query, inputs, collator->getCollatorId()));
        term->set_text("4 12");
        expressions.push_back(makeLocalMatchDAGExpr("\"4 12\"", query, inputs, collator->getCollatorId()));

        const auto [actions, names] = buildLocalMatchDAGActions(*context, inputs, expressions);
        Block block({documents});
        actions->execute(block);
        const Float64 hit = matches_short_word ? 1 : 0;
        for (size_t i = 0; i < 3; ++i)
            ASSERT_COLUMN_EQ(createColumn<Float64>({hit, hit, hit, 0, 0, 0, 0}), block.getByName(names[i]));
        ASSERT_COLUMN_EQ(createColumn<Float64>({0, 0, 0, 0, 0, 1, 1}), block.getByName(names[3]));
        ASSERT_COLUMN_EQ(createColumn<Float64>({0, 0, 0, 0, 0, 0, 0}), block.getByName(names[4]));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanNgramStopwordSettings)
try
{
    const auto make_metadata = [](UInt32 token_size, bool enable_stopword) {
        tipb::LocalMatchAgainstBooleanQuery boolean_query;
        boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
        boolean_query.set_ngram_token_size(token_size);
        boolean_query.set_stopword_mode(
            enable_stopword ? tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin
                            : tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeDisabled);
        auto * required = boolean_query.add_nodes();
        required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        required->set_text("the");
        return serializeLocalMatchAgainstBooleanQuery(boolean_query);
    };

    const auto query = createConstColumn<String>(3, "+the");
    const auto documents = createColumn<String>({"the", "other", "there"});

    // A stopword longer than ngram_token_size is ignored by the NGRAM parser.
    const auto size_two_metadata = createConstColumn<String>(3, make_metadata(2, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, size_two_metadata}, nullptr, true));

    // At size 3, the gram "the" is removed from both query and document.
    const auto enabled_metadata = createConstColumn<String>(3, make_metadata(3, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 0, 0}),
        executeFunction("local_match_against_boolean", {query, documents, enabled_metadata}, nullptr, true));

    tipb::LocalMatchAgainstBooleanQuery filtered_prefix;
    filtered_prefix.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
    filtered_prefix.set_ngram_token_size(2);
    filtered_prefix.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin);
    auto * prefix_node = filtered_prefix.add_nodes();
    prefix_node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    prefix_node->set_term_type(tipb::LocalMatchAgainstBooleanTermPrefix);
    prefix_node->set_text("caf");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+caf*"),
             createColumn<String>({"cafe"}),
             createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(filtered_prefix))},
            nullptr,
            true));

    // Explicit OFF keeps that gram and restores the matches.
    const auto disabled_metadata = createConstColumn<String>(3, make_metadata(3, false));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, disabled_metadata}, nullptr, true));

    // Stopword matching follows collation_server independently from the
    // MATCH column collation.
    tipb::LocalMatchAgainstBooleanQuery collated_query;
    collated_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
    collated_query.set_ngram_token_size(2);
    collated_query.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeBuiltin);
    collated_query.set_stopword_collation("utf8mb4_general_ci");
    auto * collated_required = collated_query.add_nodes();
    collated_required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    collated_required->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    collated_required->set_text("xá");
    const auto collated_metadata = createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(collated_query));
    const auto document = createColumn<String>({"xá"});
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+xá"), document, collated_metadata},
            TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI),
            true));

    // The MATCH column collation remains accent-insensitive, but the binary
    // server collation does not consider "á" to contain stopword "a".
    collated_query.set_stopword_collation("utf8mb4_bin");
    const auto binary_stopword_metadata
        = createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(collated_query));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(1, "+xá"), document, binary_stopword_metadata},
            TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI),
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanNgramPrefix)
try
{
    const auto make_metadata = [](UInt32 token_size, const String & prefix) {
        tipb::LocalMatchAgainstBooleanQuery boolean_query;
        boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserNgram);
        boolean_query.set_ngram_token_size(token_size);
        boolean_query.set_stopword_mode(tipb::LocalMatchAgainstStopwordMode::LocalMatchAgainstStopwordModeDisabled);
        auto * node = boolean_query.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermPrefix);
        node->set_text(prefix);
        return serializeLocalMatchAgainstBooleanQuery(boolean_query);
    };

    const auto query = createConstColumn<String>(4, "+caf*");
    const auto documents = createColumn<String>({"CAFE", "café", "cafe", "decaf"});
    const auto metadata = createConstColumn<String>(4, make_metadata(2, "caf"));
    const auto utf8mb4_bin = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, metadata}, utf8mb4_bin, true));

    const auto utf8mb4_general_ci = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, metadata}, utf8mb4_general_ci, true));

    const auto short_query = createConstColumn<String>(4, "+c*");
    const auto short_metadata = createConstColumn<String>(4, make_metadata(2, "c"));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {short_query, documents, short_metadata},
            utf8mb4_general_ci,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanCollationMatrix)
try
{
    const auto query = createConstColumn<String>(3, "+cafe");
    const auto documents = createColumn<String>({"CAFE", "café", "cafe"});
    const auto prefix_query = createConstColumn<String>(3, "+caf*");
    const auto make_metadata = [](tipb::LocalMatchAgainstBooleanTermType term_type, const String & term) {
        tipb::LocalMatchAgainstBooleanQuery boolean_query;
        boolean_query.set_parser(tipb::LocalMatchAgainstParser::LocalMatchAgainstParserStandard);
        auto * node = boolean_query.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(term_type);
        node->set_text(term);
        return serializeLocalMatchAgainstBooleanQuery(boolean_query);
    };
    const auto word_metadata
        = createConstColumn<String>(3, make_metadata(tipb::LocalMatchAgainstBooleanTermWord, "cafe"));
    const auto prefix_metadata
        = createConstColumn<String>(3, make_metadata(tipb::LocalMatchAgainstBooleanTermPrefix, "caf"));

    const auto utf8mb4_bin = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 0, 1}),
        executeFunction("local_match_against_boolean", {query, documents, word_metadata}, utf8mb4_bin, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 1, 1}),
        executeFunction("local_match_against_boolean", {prefix_query, documents, prefix_metadata}, utf8mb4_bin, true));

    const auto utf8mb4_0900_bin = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_0900_BIN);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 0, 1}),
        executeFunction("local_match_against_boolean", {query, documents, word_metadata}, utf8mb4_0900_bin, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {prefix_query, documents, prefix_metadata},
            utf8mb4_0900_bin,
            true));

    const auto utf8mb4_general_ci = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, word_metadata}, utf8mb4_general_ci, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {prefix_query, documents, prefix_metadata},
            utf8mb4_general_ci,
            true));

    const auto utf8mb4_unicode_ci = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, word_metadata}, utf8mb4_unicode_ci, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {prefix_query, documents, prefix_metadata},
            utf8mb4_unicode_ci,
            true));

    const auto utf8mb4_0900_ai_ci = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_0900_AI_CI);
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction("local_match_against_boolean", {query, documents, word_metadata}, utf8mb4_0900_ai_ci, true));
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 1, 1}),
        executeFunction(
            "local_match_against_boolean",
            {prefix_query, documents, prefix_metadata},
            utf8mb4_0900_ai_ci,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanSplitWordModifiers)
try
{
    const auto collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    const auto documents = createColumn<String>({"foo only", "bar only", "foo bar", "baz foo", "baz bar", "baz qux"});
    for (const auto occur :
         {tipb::LocalMatchAgainstBooleanOccurShould,
          tipb::LocalMatchAgainstBooleanOccurMust,
          tipb::LocalMatchAgainstBooleanOccurMustNot})
    {
        tipb::LocalMatchAgainstBooleanQuery query;
        auto * node = query.add_nodes();
        node->set_occur(occur);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        node->set_text("foo.bar");
        if (occur == tipb::LocalMatchAgainstBooleanOccurMustNot)
        {
            auto * positive = query.add_nodes();
            positive->set_occur(tipb::LocalMatchAgainstBooleanOccurShould);
            positive->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
            positive->set_text("baz");
        }
        const auto expected = occur == tipb::LocalMatchAgainstBooleanOccurShould
            ? createColumn<Float64>({1, 1, 1, 1, 1, 0})
            : occur == tipb::LocalMatchAgainstBooleanOccurMust ? createColumn<Float64>({0, 0, 1, 0, 0, 0})
                                                               : createColumn<Float64>({0, 0, 0, 0, 0, 1});
        const auto metadata = createConstColumn<String>(6, serializeLocalMatchAgainstBooleanQuery(query));
        ASSERT_COLUMN_EQ(
            expected,
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(6, "foo.bar"), documents, metadata},
                collator,
                true));
    }
    // The intersection for a required split word may span MATCH columns.
    tipb::LocalMatchAgainstBooleanQuery query;
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    node->set_text("foo.bar");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({1, 0}),
        executeFunction(
            "local_match_against_boolean",
            {createConstColumn<String>(2, "+foo.bar"),
             createColumn<String>({"foo", "foo"}),
             createColumn<String>({"bar", "qux"}),
             createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(query))},
            collator,
            true));
}
CATCH

TEST_F(TestLocalMatchAgainst, BuiltinStopwordLookupMatchesComparisons)
try
{
    // Independent reference: retain the old compare-based stopword rule,
    // including NGRAM's substring and source-code-point-length restriction.
    const auto & stopwords = builtin_stopwords;
    std::vector<String> candidates;
    for (const auto word : stopwords)
        candidates.emplace_back(word);
    for (const String & word :
         {"ABOUT",  "The", "THE", "WWW", "WITH",   "ábout",  "thé",        "tĥe",         "ｗｉｔｈ",
          "ｗｗｗ", "aß",  "ß",   "xá",  "áx",     "xＡ",    "Ａx",        "xáy",         "aaa",
          "AAA",    "xy",  "xyz", "foo", "数据库", "aboutx", "ａｂｏｕｔ", "ab\u0640out", "ab\uFC5Eout"})
        candidates.push_back(word);
    for (const auto collation :
         {"binary",
          "ascii_bin",
          "latin1_bin",
          "utf8_bin",
          "utf8mb4_bin",
          "utf8mb4_0900_bin",
          "utf8_general_ci",
          "utf8mb4_general_ci",
          "utf8_unicode_ci",
          "utf8mb4_unicode_ci",
          "utf8mb4_0900_ai_ci"})
    {
        const auto stopword_collator = TiDB::ITiDBCollator::getCollator(collation);
        ASSERT_NE(stopword_collator, nullptr);
        // Check the key-equality premise directly, including padding and
        // combining marks which the STANDARD tokenizer may split away.
        String key_buffer;
        auto key_copy = [&](const String & text) {
            const auto key = stopword_collator->sortKeyFastPath(text.data(), text.size(), key_buffer);
            return String(key.data, key.size);
        };
        for (const auto word : stopwords)
        {
            const String source(word);
            const auto source_key = key_copy(source);
            for (const auto & candidate : candidates)
                for (const String & suffix : {"", " ", "  ", "\u0301"})
                {
                    const String text = candidate + suffix;
                    EXPECT_EQ(
                        source_key == key_copy(text),
                        stopword_collator->compare(source.data(), source.size(), text.data(), text.size()) == 0)
                        << collation << " source=" << source << " candidate=" << text;
                }
        }
        auto equals_stopword = [&](std::string_view token, size_t length, bool restrict_length) {
            return std::any_of(stopwords.begin(), stopwords.end(), [&](const auto word) {
                return (!restrict_length || length == word.size())
                    && stopword_collator->compare(token.data(), token.size(), word.data(), word.size()) == 0;
            });
        };
        for (const auto size : {0U, 1U, 2U, 3U})
            for (const auto & candidate : candidates)
            {
                SCOPED_TRACE(fmt::format("stopword_collation={} size={} candidate={}", collation, size, candidate));
                std::vector<size_t> boundaries{0};
                for (size_t offset = 0; offset < candidate.size();)
                {
                    offset += UTF8::utf8Decode(candidate.data() + offset, candidate.size() - offset).second;
                    boundaries.push_back(offset);
                }
                bool retained = size == 0 && !equals_stopword(candidate, boundaries.size() - 1, false);
                if (size != 0)
                    for (size_t start = 0; start + size < boundaries.size(); ++start)
                    {
                        bool filtered = false;
                        for (size_t begin = start; begin < start + size; ++begin)
                            for (size_t end = begin + 1; end <= start + size; ++end)
                                filtered = filtered
                                    || equals_stopword(
                                               std::string_view(candidate).substr(
                                                   boundaries[begin],
                                                   boundaries[end] - boundaries[begin]),
                                               end - begin,
                                               true);
                        retained = retained || !filtered;
                    }
                tipb::LocalMatchAgainstBooleanQuery query;
                query.set_parser(
                    size == 0 ? tipb::LocalMatchAgainstParserStandard : tipb::LocalMatchAgainstParserNgram);
                query.set_ngram_token_size(size);
                query.set_innodb_ft_min_token_size(1);
                query.set_innodb_ft_max_token_size(84);
                query.set_stopword_collation(collation);
                auto * node = query.add_nodes();
                node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
                node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
                node->set_text(candidate);
                // Repeated rows exercise key-buffer reuse. Column and server
                // collations are deliberately independent.
                for (const auto match_collation : {"utf8mb4_bin", "utf8mb4_general_ci"})
                    ASSERT_COLUMN_EQ(
                        createColumn<Float64>({retained ? 1.0 : 0.0, retained ? 1.0 : 0.0}),
                        executeFunction(
                            "local_match_against_boolean",
                            {createConstColumn<String>(2, candidate),
                             createColumn<String>({candidate, candidate}),
                             createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(query))},
                            TiDB::ITiDBCollator::getCollator(match_collation),
                            true));
            }
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, NgramSlidingStopwordWindows)
try
{
    InferredDataVector<Nullable<String>> documents{
        "",
        "z",
        "zzaz",
        "zzazzzzzzzzzzz",
        "zthe",
        "zzthezz",
        "zzthezzzzzzzzzz",
        "zaboutzz",
        "zaboutzaboutzzzzzz",
        "zzazzizzz",
        "za zzzzzzzzzzz",
        "zzz!zzz",
        "zThezz",
        "zTHEzz",
        "zthézz",
        "ztĥezz",
        "zｗｉｔｈzz",
        "zｗｗｗzz",
        "zázz",
        "zＡzz",
        "zßzz",
        "z\u0301azz",
        "z🙃a🙃zz",
        "z数据azzz",
        "ZTHEZZ",
        String("za\0zzzzzzzzzz", 13),
        String("zthe\xffzzzzzzzzzz"),
        String("\xffzzzzzzzzzz"),
        "zzazzazzzzzzzzzzzzz",
        "zaboutzzzzzzzzzz",
        "z",
        {},
        "zzzzzzzzzzzz"};
    // Deterministic mixed runs, ending candidates and repeated rows. The
    // reference below never uses the optimized lookup or sliding state.
    UInt32 seed = 70485;
    const std::array<String, 8> pieces{"z", "a", "i", "the", "about", "thé", "🙃", "!"};
    for (size_t row = 0; row < 24; ++row)
    {
        String text;
        for (size_t i = 0; i < 12; ++i)
        {
            seed = seed * 1664525 + 1013904223;
            text += pieces[(seed >> 16) % pieces.size()];
        }
        documents.emplace_back(std::move(text));
    }

    for (const auto stopword_collation :
         {"binary",
          "ascii_bin",
          "latin1_bin",
          "utf8_bin",
          "utf8mb4_bin",
          "utf8mb4_0900_bin",
          "utf8_general_ci",
          "utf8mb4_general_ci",
          "utf8_unicode_ci",
          "utf8mb4_unicode_ci",
          "utf8mb4_0900_ai_ci"})
        for (const auto match_collation : {"utf8mb4_bin", "utf8mb4_general_ci"})
            for (size_t size = 1; size <= 10; ++size)
            {
                SCOPED_TRACE(fmt::format("stopwords={} match={} size={}", stopword_collation, match_collation, size));
                const auto stopword_collator = TiDB::ITiDBCollator::getCollator(stopword_collation);
                const auto match_collator = TiDB::ITiDBCollator::getCollator(match_collation);
                auto prefix = match_collator->pattern();
                prefix->compile("z%", '\\');
                InferredDataVector<Nullable<Float64>> expected;
                for (const auto & document : documents)
                {
                    bool retained = false;
                    if (document)
                    {
                        const String & text = *document;
                        size_t run_start = 0;
                        std::vector<size_t> boundaries{0};
                        auto check_run = [&] {
                            for (size_t start = 0; start + size < boundaries.size() && !retained; ++start)
                            {
                                bool filtered = false;
                                for (size_t begin = start; begin < start + size && !filtered; ++begin)
                                    for (size_t end = begin + 1; end <= start + size && !filtered; ++end)
                                    {
                                        const auto candidate = std::string_view(text).substr(
                                            run_start + boundaries[begin],
                                            boundaries[end] - boundaries[begin]);
                                        filtered = std::any_of(
                                            builtin_stopwords.begin(),
                                            builtin_stopwords.end(),
                                            [&](auto word) {
                                                return word.size() == end - begin
                                                    && stopword_collator->compare(
                                                           candidate.data(),
                                                           candidate.size(),
                                                           word.data(),
                                                           word.size())
                                                    == 0;
                                            });
                                    }
                                const auto gram = std::string_view(text).substr(
                                    run_start + boundaries[start],
                                    boundaries[start + size] - boundaries[start]);
                                retained = !filtered && prefix->match(gram.data(), gram.size());
                            }
                        };
                        for (size_t offset = 0; offset < text.size();)
                        {
                            const auto byte = static_cast<unsigned char>(text[offset]);
                            const auto decoded = UTF8::utf8Decode(text.data() + offset, text.size() - offset);
                            if (decoded.second == 0 || decoded.first == UTF8::UTF8_Error
                                || decoded.second > text.size() - offset || (byte >= 0x80 && decoded.second == 1))
                                break;
                            if (byte < 0x80 && !LocalMatchAgainst::isTokenChar(byte))
                            {
                                check_run();
                                run_start = ++offset;
                                boundaries.assign(1, 0);
                            }
                            else
                            {
                                offset += decoded.second;
                                boundaries.push_back(offset - run_start);
                            }
                        }
                        check_run();
                    }
                    expected.emplace_back(retained ? 1.0 : 0.0);
                }
                tipb::LocalMatchAgainstBooleanQuery query;
                query.set_parser(tipb::LocalMatchAgainstParserNgram);
                query.set_ngram_token_size(size);
                query.set_stopword_collation(stopword_collation);
                auto * node = query.add_nodes();
                node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
                node->set_term_type(tipb::LocalMatchAgainstBooleanTermPrefix);
                node->set_text("z");
                ASSERT_COLUMN_EQ(
                    createColumn<Nullable<Float64>>(expected),
                    executeFunction(
                        "local_match_against_boolean",
                        {createConstColumn<String>(documents.size(), "+z*"),
                         createColumn<Nullable<String>>(documents),
                         createConstColumn<String>(documents.size(), serializeLocalMatchAgainstBooleanQuery(query))},
                        match_collator,
                        true));
            }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanASCIIAndMalformedUTF8)
try
{
    const auto collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    const auto documents = createColumn<String>(
        {"bar",
         "foo bar",
         "foobar",
         "bar!",
         String("bar\0foo", 7),
         "bar\xff"
         "foo",
         "foo\xff"
         "bar",
         "foo中bar",
         ""});
    for (const auto size : {0U, 2U, 3U})
    {
        tipb::LocalMatchAgainstBooleanQuery query;
        query.set_parser(size == 0 ? tipb::LocalMatchAgainstParserStandard : tipb::LocalMatchAgainstParserNgram);
        query.set_ngram_token_size(size);
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        auto * node = query.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        node->set_text("bar");
        ASSERT_COLUMN_EQ(
            size == 0 ? createColumn<Float64>({1, 1, 0, 1, 1, 1, 1, 0, 0})
                      : createColumn<Float64>({1, 1, 1, 1, 1, 1, 0, 1, 0}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(9, "+bar"),
                 documents,
                 createConstColumn<String>(9, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                true));
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, DocumentViewsPreserveFilteredPhrase)
try
{
    String miss;
    for (size_t i = 0; i < 4096; ++i)
        miss += "foo xyz zoo ";
    for (const bool ngram : {false, true})
        for (const bool stopwords : {false, true})
            for (const auto collation : {"utf8mb4_bin", "utf8mb4_general_ci"})
            {
                SCOPED_TRACE(fmt::format("ngram={} stopwords={} collation={}", ngram, stopwords, collation));
                tipb::LocalMatchAgainstBooleanQuery query;
                query.set_parser(ngram ? tipb::LocalMatchAgainstParserNgram : tipb::LocalMatchAgainstParserStandard);
                query.set_ngram_token_size(3);
                query.set_stopword_mode(
                    stopwords ? tipb::LocalMatchAgainstStopwordModeBuiltin
                              : tipb::LocalMatchAgainstStopwordModeDisabled);
                auto * phrase = query.add_nodes();
                phrase->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
                phrase->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
                phrase->set_text("foo the zoo");
                auto * excluded = query.add_nodes();
                excluded->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
                excluded->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
                excluded->set_text("blocked");
                ASSERT_COLUMN_EQ(
                    createColumn<Nullable<Float64>>({1, 1, 1, 0, 0}),
                    executeFunction(
                        "local_match_against_boolean",
                        {createConstColumn<String>(5, "+\"foo the zoo\" -blocked"),
                         createColumn<Nullable<String>>({miss, "foo the zoo", {}, "", miss}),
                         createColumn<Nullable<String>>(
                             {"foo the zoo", miss, "foo the zoo", "foo the zoo blocked", miss}),
                         createConstColumn<String>(5, serializeLocalMatchAgainstBooleanQuery(query))},
                        TiDB::ITiDBCollator::getCollator(collation),
                        true));
            }
}
CATCH

TEST_F(TestLocalMatchAgainst, NgramDocumentViewsAndPositions)
try
{
    // Overlapping grams in separate runs still have consecutive positions;
    // short runs contribute none. Exercise vector growth, scratch reuse and
    // successive large/small/NULL documents without borrowing scratch memory.
    for (const auto size : {1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U, 9U, 10U})
        for (const bool chinese : {false, true})
            for (const auto collation : {"", "utf8mb4_bin", "utf8mb4_general_ci"})
            {
                SCOPED_TRACE(fmt::format("size={} chinese={} collation={}", size, chinese, collation));
                const String alphabet = chinese ? "甲乙丙丁戊己庚辛壬癸子丑" : "ABCDEFGHIJKL";
                const size_t width = chinese ? 3 : 1;
                const String query_text = alphabet.substr(0, (size + 1) * width);
                const String first = query_text.substr(0, size * width);
                const String last = query_text.substr(width);
                const String short_run(size - 1, 'z');
                const String padding(4096, 'z');
                const auto documents = createColumn<Nullable<String>>(
                    {padding + " " + query_text,
                     query_text,
                     first + "!" + last,
                     first + "!" + String(size, 'z') + "!" + last,
                     first + "!" + short_run + "!" + last,
                     query_text + "\xff" + padding,
                     first + "\xff" + last,
                     {},
                     "",
                     query_text + "!" + padding});
                tipb::LocalMatchAgainstBooleanQuery query;
                query.set_parser(tipb::LocalMatchAgainstParserNgram);
                query.set_ngram_token_size(size);
                query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
                auto * node = query.add_nodes();
                node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
                node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
                node->set_text(query_text);
                ASSERT_COLUMN_EQ(
                    createColumn<Nullable<Float64>>({1, 1, 1, 0, 1, 1, 0, 0, 0, 1}),
                    executeFunction(
                        "local_match_against_boolean",
                        {createConstColumn<String>(10, query_text),
                         documents,
                         createConstColumn<String>(10, serializeLocalMatchAgainstBooleanQuery(query))},
                        String(collation).empty() ? nullptr : TiDB::ITiDBCollator::getCollator(collation),
                        true));
            }
}
CATCH

TEST_F(TestLocalMatchAgainst, MatchBooleanUnicodeTokenBoundaries)
try
{
    const auto collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    const auto documents = createColumn<String>(
        {"foo🙃bar",
         "foo👁bar",
         "foo bar",
         "foobar",
         "foo𞤀bar",
         "foo𝟙bar",
         "foo\U0002EBF0bar",
         "foo\xff"
         "bar",
         "foo\u088Fbar"});
    for (const auto size : {0U, 2U, 3U})
    {
        tipb::LocalMatchAgainstBooleanQuery query;
        query.set_parser(size == 0 ? tipb::LocalMatchAgainstParserStandard : tipb::LocalMatchAgainstParserNgram);
        query.set_ngram_token_size(size);
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        auto * node = query.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        node->set_text(size == 0 ? "foo" : "foob");
        ASSERT_COLUMN_EQ(
            size == 0 ? createColumn<Float64>({1, 1, 1, 0, 1, 1, 1, 1, 0})
                      : createColumn<Float64>({0, 0, 0, 1, 0, 0, 0, 0, 0}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(documents.column->size(), node->text()),
                 documents,
                 createConstColumn<String>(documents.column->size(), serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                true));
        // TiDB's version-2 NGRAM Boolean lexer emits "bar" for this search.
        node->set_text(size == 0 ? "𞤀bar" : "bar");
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({1, 1, 1}),
            executeFunction(
                "local_match_against_boolean",
                {createConstColumn<String>(3, "+𞤀bar"),
                 createColumn<String>({"foo𞤀bar", "𞤀bar", "foo bar"}),
                 createConstColumn<String>(3, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                true));
    }
}
CATCH

TEST(LocalMatchAgainstTokenChars, Unicode17Classification)
{
    for (const UInt32 code_point : {0x1F643U, 0x1F441U, 0x301U, 0xFFFDU, 0x110000U})
        EXPECT_FALSE(LocalMatchAgainst::isTokenChar(code_point)) << code_point;
    for (const UInt32 code_point : {0x5FU, 0x88FU, 0x4E2DU, 0xE9U, 0x1D7D9U, 0x1E900U, 0x2EBF0U})
        EXPECT_TRUE(LocalMatchAgainst::isTokenChar(code_point)) << code_point;
    UInt32 previous = 127;
    for (const auto & span : LocalMatchAgainst::token_char_ranges)
    {
        ASSERT_GT(span.first, previous);
        ASSERT_LE(span.first, span.last);
        for (UInt32 code_point = previous + 1; code_point < span.first; ++code_point)
            ASSERT_FALSE(LocalMatchAgainst::isTokenChar(code_point)) << code_point;
        for (UInt32 code_point = span.first; code_point <= span.last; ++code_point)
            ASSERT_TRUE(LocalMatchAgainst::isTokenChar(code_point)) << code_point;
        previous = span.last;
    }
    for (UInt32 code_point = previous + 1; code_point <= 0x10FFFFU; ++code_point)
        ASSERT_FALSE(LocalMatchAgainst::isTokenChar(code_point)) << code_point;

    // FNV-1a over one 0/1 byte per code point, U+0000..U+10FFFF. The paired
    // TiDB tests hash Go's Unicode 17.0.0 IsLetter/IsNumber/'_' classification
    // identically. The fingerprint catches changes to the shared classification.
    std::uint64_t fingerprint = 14695981039346656037ULL;
    for (UInt32 code_point = 0; code_point <= 0x10FFFFU; ++code_point)
    {
        fingerprint ^= static_cast<std::uint64_t>(LocalMatchAgainst::isTokenChar(code_point));
        fingerprint *= 1099511628211ULL;
    }
    EXPECT_EQ(0x0b93995fa724afa0ULL, fingerprint);
}

namespace
{
ColumnWithTypeAndName runMatcher(
    const ColumnsWithTypeAndName & columns,
    TiDB::TiDBCollatorPtr collator,
    LocalMatchAgainstTest::Matcher strategy,
    LocalMatchAgainstTest::Work & work,
    size_t budget = 4 * 1024 * 1024,
    UInt32 generation = 0,
    FunctionPtr reuse = {})
{
    auto function = reuse ? reuse : LocalMatchAgainstTest::create(strategy, work, budget, generation);
    function->setCollator(collator);
    Block block;
    DataTypes types;
    ColumnNumbers arguments;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        auto column = columns[i];
        column.name = "argument" + std::to_string(i);
        block.insert(column);
        types.push_back(column.type);
        arguments.push_back(i);
    }
    block.insert({nullptr, function->getReturnTypeImpl(types), "result"});
    function->executeImpl(block, arguments, columns.size());
    return block.getByPosition(columns.size());
}

tipb::LocalMatchAgainstBooleanQuery exactQuery(size_t terms, bool duplicate = false)
{
    tipb::LocalMatchAgainstBooleanQuery query;
    query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
    for (size_t i = 0; i < terms; ++i)
    {
        auto * node = query.add_nodes();
        node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
        node->set_text(duplicate ? "apple" : "query" + std::to_string(i));
    }
    return query;
}
} // namespace

TEST_F(TestLocalMatchAgainst, NgramRejectsImpossibleShortTermsBeforeScanning)
try
{
    using namespace LocalMatchAgainstTest;
    const auto documents = createColumn<String>(
        {"\u2063"
         "4"
         "\u2063",
         "xy zz yz",
         "4x",
         "中x"});
    constexpr size_t rows = 4;
    const auto word = tipb::LocalMatchAgainstBooleanTermWord;
    const auto phrase = tipb::LocalMatchAgainstBooleanTermPhrase;
    const auto prefix = tipb::LocalMatchAgainstBooleanTermPrefix;
    Work work;
    const auto function = create(Matcher::Automatic, work);
    auto check = [&](const auto & query, TiDB::TiDBCollatorPtr collator, const auto & expected, size_t scanned_rows) {
        work = {};
        ASSERT_COLUMN_EQ(
            expected,
            runMatcher(
                {createConstColumn<String>(rows, "query"),
                 documents,
                 createConstColumn<String>(rows, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                Matcher::Automatic,
                work,
                0,
                0,
                function));
        EXPECT_EQ(scanned_rows, work.linear_columns);
    };

    for (const auto id : exact_route_collations)
    {
        SCOPED_TRACE(id);
        const auto * collator = TiDB::ITiDBCollator::getCollator(id);
        const bool uca = id == TiDB::ITiDBCollator::UTF8_UNICODE_CI || id == TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI
            || id == TiDB::ITiDBCollator::UTF8MB4_0900_AI_CI;
        for (const auto type : {word, phrase})
        {
            auto query = makeRequiredLocalMatchQuery("4", type);
            query.set_parser(tipb::LocalMatchAgainstParserNgram);
            query.set_ngram_token_size(2);
            query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
            check(query, collator, createColumn<Float64>({uca ? 1.0 : 0.0, 0, 0, 0}), uca ? rows : 0);
        }
    }

    for (const auto name : {"utf8mb4_bin", "utf8mb4_general_ci"})
    {
        SCOPED_TRACE(name);
        const auto * collator = TiDB::ITiDBCollator::getCollator(name);
        auto query = makeRequiredLocalMatchQuery("中");
        query.set_parser(tipb::LocalMatchAgainstParserNgram);
        query.set_ngram_token_size(2);
        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeDisabled);
        auto * node = query.mutable_nodes(0);
        const auto no_match = createColumn<Float64>({0, 0, 0, 0});
        const auto matches_xy = createColumn<Float64>({0, 1, 0, 0});
        check(query, collator, no_match, 0);

        node->set_text("4");
        node->set_term_type(prefix);
        check(query, collator, createColumn<Float64>({1, 0, 1, 0}), rows);

        node->set_term_type(phrase);
        node->set_text("xy 4 yz");
        check(query, collator, no_match, 0);

        query.set_stopword_mode(tipb::LocalMatchAgainstStopwordModeBuiltin);
        node->set_text("xy a yz");
        check(query, collator, no_match, 0);
        node->set_text("a xy");
        check(query, collator, matches_xy, rows);

        node->set_text("4");
        node->set_term_type(word);
        auto * required = query.add_nodes();
        required->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
        required->set_term_type(word);
        required->set_text("xy");
        check(query, collator, no_match, 0);
        for (const auto occur : {tipb::LocalMatchAgainstBooleanOccurShould, tipb::LocalMatchAgainstBooleanOccurMustNot})
        {
            node->set_occur(occur);
            check(query, collator, matches_xy, rows);
        }
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, FilteredPhraseAnalyzesRawColumnOnDemand)
try
{
    const auto * collator = TiDB::ITiDBCollator::getCollator("utf8mb4_bin");
    for (const auto parser : {tipb::LocalMatchAgainstParserStandard, tipb::LocalMatchAgainstParserNgram})
    {
        SCOPED_TRACE(parser);
        tipb::LocalMatchAgainstBooleanQuery query;
        query.set_parser(parser);
        query.set_ngram_token_size(3);
        for (const auto * text : {"foo the zoo", "red the qux"})
        {
            auto * phrase = query.add_nodes();
            phrase->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
            phrase->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
            phrase->set_text(text);
        }
        const ColumnsWithTypeAndName columns{
            createConstColumn<String>(6, "+\"foo the zoo\" +\"red the qux\""),
            createColumn<Nullable<String>>(
                {"unrelated", "foo the zoo red the qux", "foo xyz zoo red the qux", "foo xyz zoo", "foo the zoo", {}}),
            createColumn<Nullable<String>>(
                {"filler", "filler", "foo the zoo", "filler", "red the qux", "foo the zoo red the qux"}),
            createConstColumn<String>(6, serializeLocalMatchAgainstBooleanQuery(query))};
        LocalMatchAgainstTest::Work work;
        ASSERT_COLUMN_EQ(
            createColumn<Nullable<Float64>>({0, 1, 1, 0, 1, 1}),
            runMatcher(columns, collator, LocalMatchAgainstTest::Matcher::Automatic, work));
        // Raw scans by row: 0, 1 (two clauses share a scan), 2, 1, 2, 1.
        EXPECT_EQ(work.unfiltered_column_analyses, 7);
    }
}
CATCH

TEST_F(TestLocalMatchAgainst, ExactRouteWorkAndBucketDeduplication)
{
    using namespace LocalMatchAgainstTest;
    CountingMatchCollator collator;
    auto query = exactQuery(100);
    String document;
    for (size_t i = 0; i < 1000; ++i)
        document += "document ";
    const auto columns = ColumnsWithTypeAndName{
        createConstColumn<String>(1, "query"),
        createColumn<String>({document}),
        createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))};
    Work linear, indexed;
    const auto expected = runMatcher(columns, &collator, Matcher::Linear, linear);
    EXPECT_EQ(100000, collator.comparisons);
    collator.comparisons = 0;
    ASSERT_COLUMN_EQ(expected, runMatcher(columns, &collator, Matcher::Automatic, indexed));
    EXPECT_EQ(0, collator.comparisons);
    EXPECT_EQ(1, indexed.indexed_columns);
    EXPECT_EQ(1000, indexed.key_lookups);
    EXPECT_EQ(0, indexed.term_references);

    query = exactQuery(100, true);
    auto * prohibited = query.add_nodes();
    prohibited->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    prohibited->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    prohibited->set_text("absent");
    document.clear();
    for (size_t i = 0; i < 500; ++i)
        document += "apple ";
    const auto multi = ColumnsWithTypeAndName{
        createConstColumn<String>(2, "query"),
        createColumn<String>({document, "absent"}),
        createColumn<String>({document, document}),
        createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(query))};
    Work dedup;
    ASSERT_COLUMN_EQ(createColumn<Float64>({1, 0}), runMatcher(multi, &collator, Matcher::Indexed, dedup));
    EXPECT_EQ(101, dedup.term_references); // 100 positive references, then one rejection in row 2.
    EXPECT_EQ(1001, dedup.key_lookups);
}

TEST_F(TestLocalMatchAgainst, ExactRouteDifferentialAndFallbacks)
{
    using namespace LocalMatchAgainstTest;
    std::mt19937 random(20261030);
    const std::array<String, 12> words{
        "apple",
        "APPLE",
        "banana",
        "cafe",
        "café",
        "Straße",
        "strasse",
        "ᅠᅠᅠ",
        "中文文本",
        "foo.bar",
        "abc",
        "ＡＢＣ"};
    for (const auto id :
         {TiDB::ITiDBCollator::UTF8MB4_BIN,
          TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI,
          TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI,
          TiDB::ITiDBCollator::UTF8MB4_0900_AI_CI})
    {
        const auto * const collator = TiDB::ITiDBCollator::getCollator(id);
        for (size_t iteration = 0; iteration < 64; ++iteration)
        {
            auto query = exactQuery(0);
            for (size_t i = 0; i < 25; ++i)
            {
                auto * node = query.add_nodes();
                node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
                const auto mode = iteration % 4;
                node->set_occur(
                    mode == 0       ? tipb::LocalMatchAgainstBooleanOccurShould
                        : mode == 1 ? tipb::LocalMatchAgainstBooleanOccurMust
                                    : static_cast<tipb::LocalMatchAgainstBooleanOccur>(1 + random() % 3));
                node->set_text(words[random() % words.size()]);
                if (mode == 3 && node->occur() == tipb::LocalMatchAgainstBooleanOccurMustNot)
                    node->set_text("absent");
            }
            std::vector<String> left(8), right(8);
            for (size_t row = 0; row < left.size(); ++row)
                for (size_t i = 0; i < 60; ++i)
                {
                    left[row] += words[random() % words.size()] + ' ';
                    right[row] += words[random() % words.size()] + ' ';
                }
            const ColumnsWithTypeAndName columns{
                createConstColumn<String>(8, "query"),
                createColumn<String>(left),
                createColumn<String>(right),
                createConstColumn<String>(8, serializeLocalMatchAgainstBooleanQuery(query))};
            Work old_work, new_work;
            ASSERT_COLUMN_EQ(
                runMatcher(columns, collator, Matcher::Linear, old_work),
                runMatcher(
                    columns,
                    collator,
                    Matcher::Indexed,
                    new_work,
                    4 * 1024 * 1024,
                    std::numeric_limits<UInt32>::max() - 1));
        }
    }
    auto query = exactQuery(100, true);
    String document;
    for (size_t i = 0; i < 100; ++i)
        document += "apple ";
    const auto check = [&](const auto & q, TiDB::TiDBCollatorPtr collator, size_t budget) {
        const ColumnsWithTypeAndName columns{
            createConstColumn<String>(1, "query"),
            createColumn<String>({document}),
            createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(q))};
        Work old_work, new_work;
        ASSERT_COLUMN_EQ(
            runMatcher(columns, collator, Matcher::Linear, old_work),
            runMatcher(columns, collator, Matcher::Indexed, new_work, budget));
        EXPECT_EQ(0, new_work.indexed_columns);
    };
    const auto * collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    check(query, collator, 1);
    check(query, nullptr, 4 * 1024 * 1024);
    CountingMatchCollator unsupported(false);
    check(query, &unsupported, 4 * 1024 * 1024);
    query.mutable_nodes(0)->set_term_type(tipb::LocalMatchAgainstBooleanTermPrefix);
    check(query, collator, 4 * 1024 * 1024);
    query.mutable_nodes(0)->set_term_type(tipb::LocalMatchAgainstBooleanTermPhrase);
    check(query, collator, 4 * 1024 * 1024);
    query.set_parser(tipb::LocalMatchAgainstParserNgram);
    check(query, collator, 4 * 1024 * 1024);
}

TEST_F(TestLocalMatchAgainst, ExactRouteEquivalentProhibitedAndColumnFallback)
{
    using namespace LocalMatchAgainstTest;
    const auto * const collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI);
    auto query = exactQuery(100, true);
    auto * node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMustNot);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    node->set_text("APPLE");
    Work work;
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        runMatcher(
            {createConstColumn<String>(1, "query"),
             createColumn<String>({"apple"}),
             createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))},
            collator,
            Matcher::Indexed,
            work));

    query = exactQuery(100, true);
    query.set_innodb_ft_max_token_size(10000);
    node = query.add_nodes();
    node->set_occur(tipb::LocalMatchAgainstBooleanOccurMust);
    node->set_term_type(tipb::LocalMatchAgainstBooleanTermWord);
    node->set_text("banana");
    String oversized(5000, 'x');
    Work fallback;
    const auto result = runMatcher(
        {createConstColumn<String>(2, "query"),
         createColumn<String>({"apple", "apple"}),
         createColumn<String>({oversized + " banana", oversized}),
         createConstColumn<String>(2, serializeLocalMatchAgainstBooleanQuery(query))},
        collator,
        Matcher::Indexed,
        fallback);
    ASSERT_COLUMN_EQ(createColumn<Float64>({1, 0}), result);
    EXPECT_EQ(2, fallback.indexed_columns);
    EXPECT_EQ(2, fallback.linear_columns);
}

TEST_F(TestLocalMatchAgainst, ExactRouteTokenThresholdForLargeBlocks)
{
    using namespace LocalMatchAgainstTest;
    const auto * const collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    for (size_t rows : {127, 128})
    {
        for (size_t tokens : {15, 16, 31, 32})
        {
            String document = "a";
            for (size_t i = 1; i < tokens; ++i)
                document += " a";
            for (size_t terms : {63, 64, 99, 100})
            {
                SCOPED_TRACE(::testing::Message() << "rows=" << rows << " tokens=" << tokens << " terms=" << terms);
                auto query = exactQuery(terms, true);
                query.set_innodb_ft_min_token_size(1);
                query.set_innodb_ft_max_token_size(84);
                const ColumnsWithTypeAndName columns{
                    createConstColumn<String>(rows, "query"),
                    createColumn<String>(std::vector<String>(rows, document)),
                    createConstColumn<String>(rows, serializeLocalMatchAgainstBooleanQuery(query))};
                Work linear, automatic;
                ASSERT_COLUMN_EQ(
                    runMatcher(columns, collator, Matcher::Linear, linear),
                    runMatcher(columns, collator, Matcher::Automatic, automatic));
                const bool indexed = rows == 128 ? terms >= 64 && tokens >= 16 : terms >= 100 && tokens >= 32;
                EXPECT_EQ(indexed ? 1 : 0, automatic.route_builds);
                EXPECT_EQ(indexed ? rows : 0, automatic.indexed_columns);
                EXPECT_EQ(indexed ? 0 : rows, automatic.linear_columns);
            }
        }
    }
}

TEST_F(TestLocalMatchAgainst, ExactRouteThresholdNullableAndReusedBlocks)
{
    using namespace LocalMatchAgainstTest;
    const auto * const collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_GENERAL_CI);
    String document;
    for (size_t i = 0; i < 100; ++i)
        document += "apple ";
    for (size_t count : {1, 4, 15, 16, 17, 99, 100, 101})
    {
        const auto query = exactQuery(count, true);
        Work work;
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({1}),
            runMatcher(
                {createConstColumn<String>(1, "query"),
                 createColumn<String>({document}),
                 createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                Matcher::Automatic,
                work));
        EXPECT_EQ(count >= 100 ? 1 : 0, work.indexed_columns);
    }
    for (size_t tokens : {31, 32})
    {
        auto query = exactQuery(100, true);
        query.set_innodb_ft_min_token_size(1);
        query.set_innodb_ft_max_token_size(84);
        String short_tokens;
        for (size_t i = 0; i < tokens; ++i)
            short_tokens += i == 0 ? "a" : " a";
        Work linear, automatic;
        const ColumnsWithTypeAndName columns{
            createConstColumn<String>(1, "query"),
            createColumn<String>({short_tokens}),
            createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))};
        ASSERT_COLUMN_EQ(
            runMatcher(columns, collator, Matcher::Linear, linear),
            runMatcher(columns, collator, Matcher::Automatic, automatic));
        EXPECT_EQ(tokens == 32 ? 1 : 0, automatic.indexed_columns);
    }
    {
        const auto query = exactQuery(100, true);
        Work short_work;
        ASSERT_COLUMN_EQ(
            createColumn<Float64>({1}),
            runMatcher(
                {createConstColumn<String>(1, "query"),
                 createColumn<String>({"apple"}),
                 createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                Matcher::Automatic,
                short_work));
        EXPECT_EQ(0, short_work.route_builds);
        EXPECT_EQ(1, short_work.linear_columns);
    }
    Work work;
    auto function = LocalMatchAgainstTest::create(Matcher::Indexed, work);
    for (size_t rows : {4, 0, 4})
    {
        const auto query = exactQuery(100, true);
        auto column = createColumn<Nullable<String>>({document, {}, "absent", document});
        column.column = column.column->cloneResized(rows);
        auto expected = createColumn<Nullable<Float64>>({1, 0, 0, 1});
        expected.column = expected.column->cloneResized(rows);
        ASSERT_COLUMN_EQ(
            expected,
            runMatcher(
                {createConstColumn<String>(rows, "query"),
                 column,
                 createConstColumn<String>(rows, serializeLocalMatchAgainstBooleanQuery(query))},
                collator,
                Matcher::Indexed,
                work,
                4 * 1024 * 1024,
                0,
                function));
    }
    auto query = exactQuery(100, true);
    query.mutable_nodes(0)->set_text("banana");
    ASSERT_COLUMN_EQ(
        createColumn<Float64>({0}),
        runMatcher(
            {createConstColumn<String>(1, "query"),
             createColumn<String>({document}),
             createConstColumn<String>(1, serializeLocalMatchAgainstBooleanQuery(query))},
            collator,
            Matcher::Indexed,
            work,
            4 * 1024 * 1024,
            0,
            function));
}

TEST_F(TestLocalMatchAgainst, ExactRouteIndependentConcurrentExecutions)
{
    using namespace LocalMatchAgainstTest;
    const auto * const collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_UNICODE_CI);
    const auto query = exactQuery(100, true);
    String document;
    for (size_t i = 0; i < 100; ++i)
        document += "apple ";
    const ColumnsWithTypeAndName columns{
        createConstColumn<String>(4, "query"),
        createColumn<String>({document, "absent", document, "absent"}),
        createConstColumn<String>(4, serializeLocalMatchAgainstBooleanQuery(query))};
    std::vector<std::future<ColumnWithTypeAndName>> tasks;
    for (size_t i = 0; i < 8; ++i)
        tasks.push_back(std::async(std::launch::async, [&] {
            Work work;
            return runMatcher(columns, collator, Matcher::Indexed, work);
        }));
    for (auto & task : tasks)
        ASSERT_COLUMN_EQ(createColumn<Float64>({1, 0, 1, 0}), task.get());
}

TEST(LocalMatchAgainstTokenChars, ExactRouteKeyEquality)
{
    std::mt19937 random(20261030);
    for (const auto id : exact_route_collations)
    {
        SCOPED_TRACE(id);
        const auto * const collator = TiDB::ITiDBCollator::getCollator(id);
        std::unordered_map<String, String> representatives;
        std::vector<String> words{"café", "CAFE", "Straße", "strasse", "ﬁ", "fi", "ᅠ", "", "abc", "ＡＢＣ"};
        String buffer;
        for (const auto & a : words)
            for (const auto & b : words)
            {
                auto key = collator->sortKeyFastPath(a.data(), a.size(), buffer);
                const String owned(key.data, key.size);
                key = collator->sortKeyFastPath(b.data(), b.size(), buffer);
                ASSERT_EQ(
                    collator->compare(a.data(), a.size(), b.data(), b.size()) == 0,
                    owned == String(key.data, key.size));
            }
        for (UInt32 cp = 128; cp <= 0xFFFF; ++cp)
        {
            if (!LocalMatchAgainst::isTokenChar(cp))
                continue;
            String word;
            if (cp < 0x800)
            {
                word += static_cast<char>(0xC0 | cp >> 6);
                word += static_cast<char>(0x80 | (cp & 63));
            }
            else
            {
                word += static_cast<char>(0xE0 | cp >> 12);
                word += static_cast<char>(0x80 | ((cp >> 6) & 63));
                word += static_cast<char>(0x80 | (cp & 63));
            }
            const auto key = collator->sortKeyFastPath(word.data(), word.size(), buffer);
            auto [it, inserted] = representatives.emplace(String(key.data, key.size), word);
            if (!inserted)
                ASSERT_EQ(0, collator->compare(word.data(), word.size(), it->second.data(), it->second.size()));
            if (random() % 32 == 0)
                words.push_back(word);
        }
        for (size_t i = 0; i < 10000; ++i)
        {
            const String a = words[random() % words.size()] + words[random() % words.size()];
            const String b = i % 2 == 0 ? a : words[random() % words.size()] + words[random() % words.size()];
            auto key = collator->sortKeyFastPath(a.data(), a.size(), buffer);
            const String owned(key.data, key.size);
            key = collator->sortKeyFastPath(b.data(), b.size(), buffer);
            ASSERT_EQ(
                collator->compare(a.data(), a.size(), b.data(), b.size()) == 0,
                owned == String(key.data, key.size));
        }
    }
}

TEST(LocalMatchAgainstTokenChars, ExactRouteKeyEqualitySpecialCases)
{
    // Include raw collation boundaries as well as valid STANDARD tokens:
    // trailing spaces, embedded NUL, UCA expansions, zero weights and accents.
    // The two calls deliberately reuse one buffer; retain the returned size
    // and copy each key before a later call can overwrite its storage.
    const std::vector<String> words{
        "",
        " ",
        "  ",
        "abc",
        "ABC",
        "abc ",
        "abc  ",
        "abc\t",
        "cafe",
        "CAFÉ",
        "café",
        "cafe\u0301",
        "Straße",
        "strasse",
        "ﬁ",
        "fi",
        "ﬃ",
        "ffi",
        "æ",
        "ae",
        "\uFDFA",
        "\uFDFB",
        "جل جلاله",
        "㌖",
        "キロメートル",
        "x㌖y",
        "xキロメートルy",
        "㌖\u034F",
        "\u034F",
        "\u00AD",
        "\u200D",
        "\u1160",
        "\uFE0F",
        "a\u034Fb",
        "ab",
        "a\u00ADb",
        "a\u200Db",
        "a\u1160b",
        "a\uFE0Fb",
        "中文",
        "ＡＢＣ",
        "𠀀",
        "😀",
        String(1, '\0'),
        String("abc\0", 4),
        String("abc\0 ", 5),
        String("a\0b", 3),
        String(512, 'a'),
        "a"};
    for (const auto id : exact_route_collations)
    {
        const auto * const collator = TiDB::ITiDBCollator::getCollator(id);
        ASSERT_NE(collator, nullptr);
        String buffer;
        const auto key = [&](const String & word) {
            const auto result = collator->sortKeyFastPath(word.data(), word.size(), buffer);
            return String(result.data, result.size);
        };
        for (size_t i = 0; i < words.size(); ++i)
            for (size_t j = 0; j < words.size(); ++j)
            {
                SCOPED_TRACE(fmt::format("collation={} left={} right={}", id, i, j));
                const auto left = key(words[i]);
                const auto right = key(words[j]);
                ASSERT_EQ(
                    collator->compare(words[i].data(), words[i].size(), words[j].data(), words[j].size()) == 0,
                    left == right);
            }

        // Explicit expected semantics prevent a shared trimming error from
        // making the compare/key differential pass unnoticed.
        const bool padded = id != TiDB::ITiDBCollator::BINARY && id != TiDB::ITiDBCollator::UTF8MB4_0900_AI_CI
            && id != TiDB::ITiDBCollator::UTF8MB4_0900_BIN;
        SCOPED_TRACE(id);
        EXPECT_EQ(padded, collator->compare("abc", 3, "abc ", 4) == 0);
        const auto unpadded_key = key("abc");
        EXPECT_EQ(padded, unpadded_key == key("abc "));
    }
}

TEST_F(TestLocalMatchAgainst, ExactRouteMalformedUTF8AfterTokenization)
{
    using namespace LocalMatchAgainstTest;
    const std::array<String, 9> malformed{
        "\xff",
        "\x80",
        "\xc0\xaf",
        "\xe0\x80\xaf",
        "\xed\xa0\x80",
        "\xf4\x90\x80\x80",
        "\xc2",
        "\xe4\xb8",
        "\xf0\x9f"};
    String padding;
    for (size_t i = 0; i < 40; ++i)
        padding += " padding";
    for (const auto id : exact_route_collations)
        for (size_t i = 0; i < malformed.size(); ++i)
        {
            SCOPED_TRACE(fmt::format("collation={} malformed={}", id, i));
            const auto * const collator = TiDB::ITiDBCollator::getCollator(id);
            auto query = exactQuery(100);
            const auto broken = "foo" + malformed[i] + "bar";
            for (auto & node : *query.mutable_nodes())
                node.set_text(broken);
            const ColumnsWithTypeAndName columns{
                createConstColumn<String>(5, "query"),
                createColumn<String>(
                    {broken + padding, "foo bar" + padding, "foobar" + padding, "foo" + padding, padding}),
                createConstColumn<String>(5, serializeLocalMatchAgainstBooleanQuery(query))};
            Work linear, indexed, automatic;
            const auto expected = runMatcher(columns, collator, Matcher::Linear, linear);
            ASSERT_COLUMN_EQ(createColumn<Float64>({1, 1, 0, 0, 0}), expected);
            ASSERT_COLUMN_EQ(expected, runMatcher(columns, collator, Matcher::Indexed, indexed));
            ASSERT_COLUMN_EQ(expected, runMatcher(columns, collator, Matcher::Automatic, automatic));
            EXPECT_EQ(5, indexed.indexed_columns);
            EXPECT_EQ(5, automatic.indexed_columns);
        }
}

} // namespace DB::tests
