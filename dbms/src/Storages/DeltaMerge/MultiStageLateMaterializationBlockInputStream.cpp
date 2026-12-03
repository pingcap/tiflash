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

#include <Columns/countBytesInFilter.h>
#include <Common/Exception.h>
#include <Storages/DeltaMerge/DeltaMergeHelpers.h>
#include <Storages/DeltaMerge/MultiStageLateMaterializationBlockInputStream.h>

#include <algorithm>

namespace DB::DM
{
namespace
{
constexpr UInt64 runtime_stats_flush_logical_rows = static_cast<UInt64>(DEFAULT_MERGE_BLOCK_SIZE) * 64;
constexpr UInt64 runtime_stats_flush_blocks = 64;

void filterBlock(Block & block, const IColumn::Filter & filter, size_t passed_count)
{
    if (!block)
        return;

    for (auto & col : block)
    {
        if (col.column->isColumnConst())
            col.column = col.column->cut(0, passed_count);
        else
            col.column = col.column->filter(filter, passed_count);
    }
}

} // namespace

MultiStageLateMaterializationBlockInputStream::MultiStageLateMaterializationBlockInputStream(
    const ColumnDefines & columns_to_read,
    BlockInputStreamPtr stage0_filter_stream_,
    SkippableBlockInputStreamPtr stage1_filter_stream_,
    SkippableBlockInputStreamPtr final_rest_stream_,
    const PushDownExecutorPtr & residual_filter_,
    const BitmapFilterPtr & bitmap_filter_,
    const String & req_id_,
    const MultiStageLateMaterializationRuntimeStatsPtr & runtime_stats_)
    : header(toEmptyBlock(columns_to_read))
    , stage0_filter_stream(std::move(stage0_filter_stream_))
    , stage1_filter_stream(std::move(stage1_filter_stream_))
    , final_rest_stream(std::move(final_rest_stream_))
    , residual_filter(residual_filter_)
    , bitmap_filter(bitmap_filter_)
    , runtime_stats(runtime_stats_)
    , residual_filter_action(
          buildResidualFilterHeader(residual_filter_),
          residual_filter_->before_where,
          residual_filter_->filter_column_name)
    , running_topn(
          residual_filter_->topn != nullptr
              ? std::make_unique<RunningLocalTopN>(*residual_filter_->topn, *residual_filter_->filter_columns)
              : nullptr)
    , log(Logger::get(NAME, req_id_))
{
    RUNTIME_CHECK(residual_filter != nullptr);
    RUNTIME_CHECK(residual_filter->before_where != nullptr);
    RUNTIME_CHECK(residual_filter->filter_columns != nullptr);
    if (running_topn != nullptr && runtime_stats)
        runtime_stats->recordRunningTopNEnabled();
}

MultiStageLateMaterializationBlockInputStream::~MultiStageLateMaterializationBlockInputStream()
{
    flushRuntimeStatsNoThrow();
}

Block MultiStageLateMaterializationBlockInputStream::buildResidualFilterHeader(
    const PushDownExecutorPtr & residual_filter)
{
    RUNTIME_CHECK(residual_filter != nullptr);
    RUNTIME_CHECK(residual_filter->filter_columns != nullptr);

    auto filter_header = toEmptyBlock(*residual_filter->filter_columns);
    if (residual_filter->extra_cast)
        residual_filter->extra_cast->execute(filter_header);
    return filter_header;
}

IColumn::Filter MultiStageLateMaterializationBlockInputStream::composeFilters(
    const IColumn::Filter * stage0_filter,
    size_t stage0_rows,
    const IColumn::Filter & residual_filter)
{
    if (stage0_filter == nullptr)
    {
        RUNTIME_CHECK_MSG(
            residual_filter.size() == stage0_rows,
            "Unexpected residual filter size, residual_filter_size={}, stage0_rows={}",
            residual_filter.size(),
            stage0_rows);
        IColumn::Filter combined_filter;
        combined_filter.assign(residual_filter.begin(), residual_filter.end());
        return combined_filter;
    }

    RUNTIME_CHECK_MSG(
        stage0_filter->size() == stage0_rows,
        "Unexpected stage0 filter size, stage0_filter_size={}, stage0_rows={}",
        stage0_filter->size(),
        stage0_rows);

    IColumn::Filter combined_filter(stage0_rows, 0);
    size_t residual_pos = 0;
    for (size_t i = 0; i < stage0_rows; ++i)
    {
        if ((*stage0_filter)[i] == 0)
            continue;

        RUNTIME_CHECK_MSG(
            residual_pos < residual_filter.size(),
            "Residual filter is shorter than stage0 passed rows, residual_pos={}, residual_filter_size={}",
            residual_pos,
            residual_filter.size());
        combined_filter[i] = residual_filter[residual_pos];
        ++residual_pos;
    }

    RUNTIME_CHECK_MSG(
        residual_pos == residual_filter.size(),
        "Residual filter is longer than stage0 passed rows, residual_pos={}, residual_filter_size={}",
        residual_pos,
        residual_filter.size());
    return combined_filter;
}

MultiStageLateMaterializationBlockInputStream::EffectiveFilter MultiStageLateMaterializationBlockInputStream::
    buildStage0EffectiveFilter(Block & stage0_block, FilterPtr stage0_filter)
{
    EffectiveFilter effective_filter;
    const auto rows = stage0_block.rows();

    if (stage0_filter != nullptr)
    {
        RUNTIME_CHECK_MSG(
            stage0_filter->size() == rows,
            "Unexpected stage0 filter size, filter_size={}, rows={}",
            stage0_filter->size(),
            rows);
        bitmap_filter->rangeAnd(*stage0_filter, stage0_block.startOffset(), rows);
        effective_filter.filter = stage0_filter;
        effective_filter.passed_count = countBytesInFilter(*stage0_filter);
        return effective_filter;
    }

    effective_filter.holder.resize(rows);
    if (bitmap_filter->get(effective_filter.holder, stage0_block.startOffset(), rows))
    {
        effective_filter.filter = nullptr;
        effective_filter.passed_count = rows;
        return effective_filter;
    }

    effective_filter.use_holder = true;
    effective_filter.passed_count = countBytesInFilter(effective_filter.holder);
    return effective_filter;
}

void MultiStageLateMaterializationBlockInputStream::skipNextBlockOrRead(
    SkippableBlockInputStreamPtr & stream,
    const char * stream_name)
{
    if (size_t skipped_rows = stream->skipNextBlock(); skipped_rows == 0)
    {
        stream->read();
        LOG_ERROR(log, "Multi-stage late materialization skip block failed, stream={}", stream_name);
    }
}

Block MultiStageLateMaterializationBlockInputStream::readWithOptionalFilter(
    SkippableBlockInputStreamPtr & stream,
    const IColumn::Filter * filter,
    size_t passed_count,
    const char * stream_name)
{
    if (filter == nullptr)
        return stream->read();

    const auto rows = filter->size();
    if (passed_count == 0)
    {
        skipNextBlockOrRead(stream, stream_name);
        return {};
    }

    if (passed_count == rows)
        return stream->read();

    Block block;
    const auto filter_out_count = rows - passed_count;
    if (filter_out_count >= DEFAULT_MERGE_BLOCK_SIZE * 2)
    {
        block = stream->readWithFilter(*filter);
    }
    else
    {
        block = stream->read();
        filterBlock(block, *filter, passed_count);
    }
    return block;
}

size_t MultiStageLateMaterializationBlockInputStream::executeResidualFilter(
    Block & stage1_block,
    Block & filter_eval_block,
    FilterPtr & residual_filter_ptr)
{
    residual_filter_ptr = nullptr;

    if (residual_filter_action.alwaysFalse())
    {
        return 0;
    }

    filter_eval_block = stage1_block;
    if (residual_filter->extra_cast)
        residual_filter->extra_cast->execute(filter_eval_block);

    residual_filter_action.transform(filter_eval_block, residual_filter_ptr, true);
    if (!filter_eval_block)
        return 0;

    if (residual_filter_ptr == nullptr)
        return stage1_block.rows();

    RUNTIME_CHECK_MSG(
        residual_filter_ptr->size() == stage1_block.rows(),
        "Unexpected residual filter size, filter_size={}, stage1_rows={}",
        residual_filter_ptr->size(),
        stage1_block.rows());
    return countBytesInFilter(*residual_filter_ptr);
}

Block MultiStageLateMaterializationBlockInputStream::buildLateModeBlock(
    Block & stage1_block,
    const IColumn::Filter * stage0_filter,
    size_t stage0_rows,
    const IColumn::Filter & residual_filter_,
    size_t residual_passed_rows)
{
    auto combined_filter = composeFilters(stage0_filter, stage0_rows, residual_filter_);
    auto final_rest_block
        = readWithOptionalFilter(final_rest_stream, &combined_filter, residual_passed_rows, "final_rest");
    filterBlock(stage1_block, residual_filter_, residual_passed_rows);

    RUNTIME_CHECK_MSG(
        final_rest_block.startOffset() == stage1_block.startOffset(),
        "Multi-stage late materialization meets unexpected block unmatched in late mode, stage1_block: "
        "[start_offset={}, rows={}], final_rest_block: [start_offset={}, rows={}], pass_count={}",
        stage1_block.startOffset(),
        stage1_block.rows(),
        final_rest_block.startOffset(),
        final_rest_block.rows(),
        residual_passed_rows);
    return hstackBlocks({std::move(stage1_block), std::move(final_rest_block)}, header);
}

Block MultiStageLateMaterializationBlockInputStream::buildDirectModeBlock(
    Block & stage1_block,
    const IColumn::Filter * stage0_filter,
    size_t stage0_passed_rows,
    const IColumn::Filter * residual_filter_,
    size_t residual_passed_rows)
{
    auto final_rest_block = readWithOptionalFilter(final_rest_stream, stage0_filter, stage0_passed_rows, "final_rest");

    RUNTIME_CHECK_MSG(
        final_rest_block.startOffset() == stage1_block.startOffset(),
        "Multi-stage late materialization meets unexpected block unmatched in direct mode, stage1_block: "
        "[start_offset={}, rows={}], final_rest_block: [start_offset={}, rows={}]",
        stage1_block.startOffset(),
        stage1_block.rows(),
        final_rest_block.startOffset(),
        final_rest_block.rows());

    auto full_block = hstackBlocks({std::move(stage1_block), std::move(final_rest_block)}, header);
    if (residual_filter_ != nullptr && residual_passed_rows != full_block.rows())
        filterBlock(full_block, *residual_filter_, residual_passed_rows);
    return full_block;
}

void MultiStageLateMaterializationBlockInputStream::updateTopNAdaptiveState(
    UInt64 residual_passed_rows,
    UInt64 topn_candidate_rows)
{
    if (running_topn == nullptr || topn_adaptive_disabled || residual_passed_rows == 0)
        return;

    const auto warmup_rows
        = std::max(running_topn->topK() * 4, multi_stage_late_materialization_topn_adaptive_rows_threshold);
    if (!topn_adaptive_warmed_up)
    {
        topn_adaptive_warmup_observed_rows += residual_passed_rows;
        if (topn_adaptive_warmup_observed_rows < warmup_rows)
            return;

        topn_adaptive_warmed_up = true;
        return;
    }

    topn_adaptive_input_rows += residual_passed_rows;
    topn_adaptive_candidate_rows += topn_candidate_rows;

    const auto min_input_rows_to_check
        = std::max(running_topn->topK() * 4, multi_stage_late_materialization_topn_adaptive_rows_threshold);
    if (topn_adaptive_input_rows < min_input_rows_to_check)
        return;

    if (topn_adaptive_candidate_rows * multi_stage_late_materialization_topn_adaptive_disable_ratio_denominator
        < topn_adaptive_input_rows * multi_stage_late_materialization_topn_adaptive_disable_ratio_numerator)
    {
        return;
    }

    topn_adaptive_disabled = true;
    LOG_INFO(
        log,
        "Disable running local TopN for multi-stage late materialization adaptively, warmup_rows={} input_rows={} "
        "candidate_rows={} min_input_rows_to_check={} heap_size={} disable_ratio={}/{}",
        topn_adaptive_warmup_observed_rows,
        topn_adaptive_input_rows,
        topn_adaptive_candidate_rows,
        min_input_rows_to_check,
        running_topn->heapSize(),
        multi_stage_late_materialization_topn_adaptive_disable_ratio_numerator,
        multi_stage_late_materialization_topn_adaptive_disable_ratio_denominator);
}

Block MultiStageLateMaterializationBlockInputStream::read()
{
    while (true)
    {
        Block stage0_block;
        FilterPtr stage0_filter = nullptr;
        stage0_block = stage0_filter_stream->read(stage0_filter, true);
        if (!stage0_block)
        {
            finishRuntimeStats();
            return {};
        }

        ++runtime_stats_pending_blocks;
        auto effective_stage0_filter = buildStage0EffectiveFilter(stage0_block, stage0_filter);
        local_runtime_stats.recordPushedFilter(stage0_block.rows(), effective_stage0_filter.passed_count);
        if (effective_stage0_filter.passed_count == 0)
        {
            skipNextBlockOrRead(stage1_filter_stream, "stage1_filter");
            skipNextBlockOrRead(final_rest_stream, "final_rest");
            flushRuntimeStatsIfNeeded();
            continue;
        }

        const auto * stage0_filter_ptr = effective_stage0_filter.getFilter();
        auto stage1_block = readWithOptionalFilter(
            stage1_filter_stream,
            stage0_filter_ptr,
            effective_stage0_filter.passed_count,
            "stage1_filter");

        RUNTIME_CHECK_MSG(
            stage1_block.startOffset() == stage0_block.startOffset(),
            "Multi-stage late materialization meets unexpected block unmatched after stage1 read, stage0_block: "
            "[start_offset={}, rows={}], stage1_block: [start_offset={}, rows={}], stage0_pass_count={}",
            stage0_block.startOffset(),
            stage0_block.rows(),
            stage1_block.startOffset(),
            stage1_block.rows(),
            effective_stage0_filter.passed_count);

        Block filter_eval_block;
        FilterPtr residual_filter_ptr = nullptr;
        const auto residual_passed_rows = executeResidualFilter(stage1_block, filter_eval_block, residual_filter_ptr);
        local_runtime_stats.recordResidualFilter(stage1_block.rows(), residual_passed_rows);

        if (!shouldUseRunningTopN())
        {
            if (running_topn != nullptr)
                local_runtime_stats.recordRunningTopNBypass(residual_passed_rows);
            else
                local_runtime_stats.recordFinalRestInputRows(residual_passed_rows);
        }

        if (residual_passed_rows == 0)
        {
            ++late_mode_blocks;
            skipNextBlockOrRead(final_rest_stream, "final_rest");
            flushRuntimeStatsIfNeeded();
            continue;
        }

        if (shouldUseRunningTopN())
        {
            auto topn_result = running_topn->update(stage1_block, residual_filter_ptr, residual_passed_rows);
            local_runtime_stats.recordRunningTopN(residual_passed_rows, topn_result.passed_count);
            updateTopNAdaptiveState(residual_passed_rows, topn_result.passed_count);

            if (topn_result.passed_count == 0)
            {
                ++late_mode_blocks;
                skipNextBlockOrRead(final_rest_stream, "final_rest");
                flushRuntimeStatsIfNeeded();
                continue;
            }

            if (topn_result.passed_count == stage1_block.rows())
            {
                ++direct_mode_blocks;
                flushRuntimeStatsIfNeeded();
                return buildDirectModeBlock(
                    stage1_block,
                    stage0_filter_ptr,
                    effective_stage0_filter.passed_count,
                    nullptr,
                    topn_result.passed_count);
            }

            ++late_mode_blocks;
            flushRuntimeStatsIfNeeded();
            return buildLateModeBlock(
                stage1_block,
                stage0_filter_ptr,
                stage0_block.rows(),
                topn_result.filter,
                topn_result.passed_count);
        }

        if (residual_passed_rows == stage1_block.rows())
        {
            ++direct_mode_blocks;
            flushRuntimeStatsIfNeeded();
            return buildDirectModeBlock(
                stage1_block,
                stage0_filter_ptr,
                effective_stage0_filter.passed_count,
                residual_filter_ptr,
                residual_passed_rows);
        }

        RUNTIME_CHECK(residual_filter_ptr != nullptr);
        ++late_mode_blocks;
        flushRuntimeStatsIfNeeded();
        return buildLateModeBlock(
            stage1_block,
            stage0_filter_ptr,
            stage0_block.rows(),
            *residual_filter_ptr,
            residual_passed_rows);
    }
}

void MultiStageLateMaterializationBlockInputStream::flushRuntimeStats()
{
    if (local_runtime_stats.empty())
    {
        runtime_stats_pending_blocks = 0;
        return;
    }
    if (runtime_stats)
        runtime_stats->merge(local_runtime_stats);
    local_runtime_stats.reset();
    runtime_stats_pending_blocks = 0;
}

void MultiStageLateMaterializationBlockInputStream::flushRuntimeStatsNoThrow()
{
    try
    {
        finishRuntimeStats();
    }
    catch (...)
    {}
}

void MultiStageLateMaterializationBlockInputStream::flushRuntimeStatsIfNeeded()
{
    if (local_runtime_stats.pushed_filter_input_rows >= runtime_stats_flush_logical_rows
        || runtime_stats_pending_blocks >= runtime_stats_flush_blocks)
        flushRuntimeStats();
}

void MultiStageLateMaterializationBlockInputStream::finishRuntimeStats()
{
    if (runtime_stats_finished)
        return;
    runtime_stats_finished = true;

    flushRuntimeStats();
    if (runtime_stats)
        runtime_stats->finishStream(
            late_mode_blocks,
            direct_mode_blocks,
            running_topn != nullptr ? running_topn->heapSize() : 0,
            topn_adaptive_disabled,
            topn_adaptive_warmup_observed_rows,
            topn_adaptive_input_rows,
            topn_adaptive_candidate_rows);
}

} // namespace DB::DM
