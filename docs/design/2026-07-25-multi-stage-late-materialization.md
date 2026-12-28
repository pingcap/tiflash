# Multi-stage late materialization in TiFlash

- Author: xufei
- Discussion PR: [#10999](https://github.com/pingcap/tiflash/pull/10999), [master port #11381](https://github.com/pingcap/tiflash/pull/11381)
- Tracking Issue: [#11003](https://github.com/pingcap/tiflash/issues/11003)

This document describes how multi-stage late materialization (MSLM) handles Selection in TiFlash. The [Running Local TopN design](2026-07-26-running-local-topn-for-mslm.md) describes the optional TopN extension.

## Table of contents

- [Background](#background)
- [Goals](#goals)
- [Non-goals](#non-goals)
- [Existing implementation](#existing-implementation)
- [Design overview](#design-overview)
- [Eligibility](#eligibility)
- [Execution](#execution)
- [Choosing a read strategy per block](#choosing-a-read-strategy-per-block)
- [Column reuse and MVCC](#column-reuse-and-mvcc)
- [Runtime statistics](#runtime-statistics)
- [Implementation plan](#implementation-plan)
- [Test plan](#test-plan)
- [Risks](#risks)
- [Alternatives](#alternatives)
- [Open questions](#open-questions)

## Background

Consider a TiFlash query with the following characteristics.

- The predicates eliminate a significant number of rows.
- The `SELECT` list is wide, often more than 20 columns.
- The query accesses cold data, so reading columns requires substantial disk I/O.
- TiDB pushes some predicates into the late materialization filter in TableScan and leaves the remaining predicates in a Selection above TableScan.

The following query projects 28 columns.

```sql
SELECT
  /*+ ignore_plan_cache() read_from_storage(tiflash[t]) */
  t.c1,
  t.c2,
  t.c3,
  t.c4,
  t.c5,
  t.c6,
  t.c7,
  t.c8,
  t.c9,
  t.c10,
  t.c11,
  t.c12,
  t.c13,
  t.c14,
  t.c15,
  t.c16,
  t.c17,
  t.c18,
  t.c19,
  t.c20,
  t.c21,
  t.c22,
  t.c23,
  t.c24,
  t.c25,
  t.c26,
  t.c27,
  t.c28
FROM t_wide t
WHERE
  t.c1 IN (?)
  AND t.c2 >= ?
  AND t.c2 <= ?
  AND t.c3 = ?
  AND t.c4 = ?
ORDER BY t.c5 DESC, t.c29 DESC
LIMIT ?, ?;
```

In the existing plan, TableScan evaluates only the predicates that the planner pushes down. The Selection above TableScan evaluates the remaining predicates. Late materialization stops at the pushed-down filters, so TableScan reads every output column before Selection can discard any more rows. This amplifies disk reads on wide tables with cold data.

MSLM extends late materialization to the residual Selection. TiFlash can then evaluate the residual predicates before reading the remaining output columns.

## Goals

- Integrate the residual Selection above TableScan into the DeltaMerge scan in pipeline execution mode.
- Defer reads of the remaining output columns so that highly selective residual predicates can eliminate much of the I/O.
- Limit overhead with static column-count thresholds and a read decision for each block. The benefit for predicates that reject few rows still requires measurement.
- Preserve TiFlash Selection semantics for casts, time zones, collations, NULLs, constant expressions, and cleanup of temporary filter columns.
- Keep the Selection executor visible in TiDB `EXPLAIN ANALYZE`. TableScan `actRows` reports the Stage 0 output count. Selection `actRows` reports the final number of candidates that MSLM emits.
- Limit the first version to the pipeline execution path.

## Non-goals

The following features are outside the scope of the first version.

- TopN pruning in selection-only mode. With `dt_enable_multi_stage_late_materialization >= 2`, eligible scans can use the Running Local TopN extension. The upper TopN executor remains in the plan.
- Merging TopN results globally across storage threads.
- Fetching the final columns through row references or a second round of point lookups.
- Estimating costs from actual column widths.
- Reworking the late materialization cost model in the TiDB planner.
- Supporting generated columns. Their presence disables the optimization.
- Attributing elapsed time, bytes, and loops separately to TableScan and Selection. Only `actRows` is split.
- Supporting the legacy `DAGPipeline` / BlockInputStream executor path.

## Existing implementation

TiFlash implements late materialization primarily through `PushDownExecutor` and `LateMaterializationBlockInputStream`. The scan involves the following components.

- `DAGStorageInterpreter::executeImpl(PipelineExecGroupBuilder & group_builder)` builds the pipeline TableScan.
- `DeltaMergeStore::read(...)` builds the DeltaMerge scan source.
- `DMSegmentThreadSourceOp` and `UnorderedSourceOp` serve as pipeline scan sources.
- `Segment::getLateMaterializationStream(...)` constructs the late materialization stream.
- `PushDownExecutor::build(...)` builds expression actions for the pushed-down filters.
- `FilterTransformAction` can return a filter bitmap.
- `DMFileReader::readWithFilter(...)` reads the remaining columns using the bitmap.

The existing read path works in five steps.

1. Read the columns that the pushed-down filters need.
2. Evaluate those filters to produce `base_filter`.
3. Use `base_filter` to read all remaining columns.
4. Combine the filter columns and the remaining columns into a complete block and return it.
5. Evaluate the remaining predicates in the Selection above TableScan.

Step 3 accounts for the excess reads. When the residual Selection rejects many rows, TiFlash has already read wide columns for rows it will discard.

## Design overview

MSLM divides the scan into three stages.

- **Stage 0** uses the existing late materialization path for pushed-down filters.
- **Stage 1** reads the columns needed by the residual Selection and evaluates its filters.
- **The final stage** reads the remaining columns needed for output.

The following names distinguish predicates, column sets, and bitmaps.

| Name | Meaning |
| --- | --- |
| `stage0_filter` | The result of applying the filters that the TiDB planner pushed into TableScan, as in the existing late materialization path. |
| `residual_filters` | The conditions in the Selection above TableScan that the planner left out of the pushed-down filters. |
| `stage1_filter_columns` | The columns needed to evaluate `residual_filters`. |
| `final_rest_columns` | Output columns outside `stage1_filter_columns`. |
| `residual_filter` | The result of applying `residual_filters` to the rows that passed Stage 0. |
| `combined_filter` | The combination of `stage0_filter` and `residual_filter` indexed by row position in the original block. It controls reads of `final_rest_columns`. |

The reader chooses a mode for each block.

```text
Original rows
  |
  | Read the Stage 0 filter columns
  v
Evaluate the pushed-down filters
  |
  | Produce stage0_filter
  v
Read stage1_filter_columns using stage0_filter
  |
  | Evaluate residual_filters
  v
Produce residual_filter
  |
  | Choose the read mode based on how many rows pass in this block
  |
  +-- LateMode
  |     Build combined_filter
  |     Read final_rest_columns using combined_filter
  |     Filter the Stage 1 block
  |     Combine the Stage 1 block and the final rest block with hstack
  |
  +-- DirectMode
        Read final_rest_columns using stage0_filter
        Combine the Stage 1 block and the final rest block with hstack
        Apply residual_filter in memory
```

DirectMode needs no additional `full_stream`. It still reads twice, first the residual filter columns and then the remaining output columns. The second read uses `stage0_filter` alone.

The current implementation uses DirectMode only when every row passes the residual filter. If some rows pass, it uses LateMode. A helper then decides whether to call `readWithFilter` or read the entire block and filter it in memory.

## Eligibility

The first version uses column counts to decide eligibility without estimating column widths.

The TiFlash setting `dt_enable_multi_stage_late_materialization` is a UInt64 with a default of `2`.

| Value | Behavior |
| --- | --- |
| `0` | Disable MSLM. |
| `1` | Enable selection-only MSLM. |
| `>= 2` | Allow Running Local TopN when the scan meets its additional requirements. Otherwise use selection-only MSLM. |

With the setting at `1` or higher, all of the following conditions must hold.

- The query uses pipeline execution.
- TableScan has pushed-down filters for Stage 0.
- A residual Selection remains above TableScan, so `filter_conditions.hasValue()` is true. The scan does not require `force_push_down_all_filters_to_scan`.
- The query uses no generated columns. The conservative check disables MSLM whenever `generated_column_infos` is nonempty.
- `keep_order` is false. The first version excludes queries that must preserve storage order.
- Bitmap filtering is enabled and fast scan is disabled.
- The existing `DAGExpressionAnalyzer` / `PushDownExecutor` path can build the residual filter expressions.
- `1 <= stage1_filter_col_cnt <= 10`.
- `final_rest_col_cnt >= 10`.
- `final_rest_col_cnt >= 2 * stage1_filter_col_cnt`.

The reader counts columns using these rules.

- Exclude handle, version, and tag columns used solely for internal MVCC visibility checks.
- Count any such columns that the query explicitly reads or filters as ordinary columns.
- Count each physical column needed by `residual_filters` once in `stage1_filter_col_cnt`.
- Count output columns outside `stage1_filter_columns` in `final_rest_col_cnt`.

MSLM imposes no extra restriction on the complexity of residual predicates. TiFlash already has to evaluate them. Moving that evaluation to Stage 1 adds no second evaluation, and the existing Selection expression path preserves the semantics.

## Execution

### Stage 0. Evaluate the pushed-down filters

Stage 0 reuses the existing late materialization implementation.

On `master`, TiFlash computes a query-level rough-set result once when it builds the segment scan. MVCC, Stage 0, Stage 1, and the final read share this result. It accounts for both the pushed-down and residual filters. TiFlash marks a pack as `All` only when both sets of filters are guaranteed to pass every row. Unsupported rough-set expressions return `Some`. Stage 1 can therefore reuse `All` safely without clearing the flag.

**Inputs**

- The original segment rows.
- `pushed_down_filter_conditions` from the TiDB TableScan.
- The Stage 0 filter columns.

**Output**

- `stage0_filter`, indexed by row position in the original block.

Stage 0 handles the MVCC visibility bitmap, pack filtering, rough-set (RS) and local index filtering, and evaluation of the pushed-down predicates. It supplies the later stages with a bitmap in the original block's row coordinates.

### Stage 1. Evaluate the residual filters

Stage 1 uses `stage0_filter` to read the columns needed by the residual predicates.

**Inputs**

- `stage0_filter`
- `stage1_filter_columns`
- `residual_filters`

**Outputs**

- `stage1_block` contains `stage1_filter_columns` and one row for each row that passed Stage 0.
- `residual_filter` is indexed by row position in `stage1_block`.

Stage 1 builds expressions through the existing Selection path.

- Build the filter expression with `DAGExpressionAnalyzer`.
- Preserve Selection semantics for casts, time zones, collations, and NULLs.
- Reuse the logic for creating and removing temporary filter columns.
- Handle constant predicates using the result returned by the expression evaluator.

Stage 1 can reread a column such as `c1` even if Stage 0 has already read it. This avoids carrying state such as `accumulated_block` or `stage_input.setStartOffset` across stages.

If the final output includes a Stage 1 column, the reader keeps it in `stage1_block` and skips it during the final read.

### Final stage. Read the remaining output columns

The final stage takes `stage0_filter`, `residual_filter`, `final_rest_columns`, and the number of rows that passed the residual filter in the current block.

**LateMode**

1. Expand `residual_filter` back to the row positions in the original block.
2. Apply a bitwise AND with `stage0_filter` to obtain `combined_filter`.
3. Read `final_rest_columns` using `combined_filter`.
4. Filter `stage1_block` using `residual_filter`.
5. Use `hstackBlocks` to combine the filtered `stage1_block` with the block of remaining columns.
6. Project the result onto the final schema.

**DirectMode**

1. Read `final_rest_columns` using `stage0_filter`.
2. Use `hstackBlocks` to combine `stage1_block` with the block of remaining columns.
3. Apply `residual_filter` to the complete block.
4. Project the result onto the final schema.

LateMode uses the following helper to compose the two filters.

```text
compose(stage0_filter, residual_filter):
  residual_pos = 0
  for i in [0, stage0_filter.size()):
    if stage0_filter[i] == 0:
      combined_filter[i] = 0
    else:
      combined_filter[i] = residual_filter[residual_pos]
      residual_pos += 1
  assert residual_pos == residual_filter.size()
```

The helper maps row positions between `stage0_filter` and `residual_filter` within the current block. It carries no offset across blocks.

## Choosing a read strategy per block

The reader makes an independent decision for each block. It does not sample residual selectivity, maintain a `Sampling` state, or use a cumulative 50% rejection threshold to fix the mode for later blocks.

| Rows that pass the residual filter | Action |
| --- | --- |
| None | Skip the corresponding block of `final_rest_columns`. |
| All | Use DirectMode and read `final_rest_columns` with `stage0_filter`. |
| Some | Use LateMode. Compose the residual filter back into the original block's row coordinates and read `final_rest_columns` with `combined_filter`. |

DirectMode and LateMode determine which logical filter applies. The physical read strategy is a separate decision. Both Stage 1 and the final stage call `readWithOptionalFilter`.

| Filter result | Physical read |
| --- | --- |
| No filter or all rows pass | Call `read()`. |
| No rows pass | Skip the block. |
| Some rows pass and at least `DEFAULT_MERGE_BLOCK_SIZE * 2` rows are rejected | Call `readWithFilter()`. |
| Some rows pass and fewer rows are rejected | Call `read()` for the entire block and filter in memory. |

The threshold uses the absolute number of rejected rows, regardless of the rejection rate. It avoids calling `readWithFilter` for small blocks or when few rows would be skipped. Splitting reads and combining blocks still have fixed costs. Benchmarks must establish whether MSLM helps when residual filters reject few rows.

Running Local TopN has a separate mechanism for disabling pruning. Each stream warms up on at least `max(4 * K, 8192)` rows that pass the residual filters, then observes at least that many additional input rows. If the observed TopN candidate ratio reaches 70% or higher, the stream disables TopN pruning for subsequent blocks. The per-block selection rules stay the same, and Stage 1 continues to read the sort columns already in its schema. See the [Running Local TopN design](2026-07-26-running-local-topn-for-mslm.md) for details.

## Column reuse and MVCC

### Rereading Stage 0 columns

The first version does not retain user columns across the Stage 0 boundary. If both stages need `c1`, Stage 0 reads it for the pushed-down filter and Stage 1 can read it again for the residual filters or the final output.

Columns read in Stage 0 are usually still in cache. Rereading them avoids carrying blocks, offsets, and row mappings across stages, which simplifies the implementation and reduces the risk of alignment errors.

### Reusing Stage 1 columns in the output

The final output block can use any column in `stage1_block` that belongs to the output schema. Exclude these reusable columns from `final_rest_columns`. The existing `hstackBlocks` mechanism can then assemble the result without an `accumulated_block`.

```text
output_block = hstackBlocks(filtered_stage1_block, final_rest_block)
project(output_block, final_schema)
```

### MVCC columns

The DeltaMerge read layer uses the handle, version, and tag columns to build the MVCC visibility bitmap. When the query does not explicitly request these internal columns, the reader excludes them from the eligibility counts, `stage1_filter_columns`, and `final_rest_columns`. MSLM does not need to reread them.

MVCC aligns rows using row IDs, row positions within the segment, and the bitmap. Later reads of user columns can use the same segment block coordinates and bitmap. This avoids rereading the three MVCC columns and repeating the stable/delta merge.

If the query explicitly reads or filters a handle, version, or tag column, treat it like any other column.

- Include it in `stage1_filter_columns` if a residual filter needs it.
- Supply it from the Stage 1 output or `final_rest_columns` if the final output needs it.

## Runtime statistics

In the first version, only the pipeline path supports MSLM. It registers profiling information through `DAGContext::addOperatorProfileInfos`.

- TableScan registers the current scan pipeline's `OperatorProfileInfoPtr` under its executor ID.
- An ordinary pushed-down Selection appends `FilterTransformOp` and `ExpressionTransformOp`, then registers the current profile under the Selection executor ID.

When MSLM evaluates the residual Selection, the pipeline skips the original Selection transform. Registering the scan pipeline's profile under the Selection ID keeps the Selection execution summary visible in TiDB `EXPLAIN ANALYZE`.

```cpp
dag_context.addOperatorProfileInfos(
    table_scan.getTableScanExecutorID(),
    group_builder.getCurProfileInfos(),
    /*is_append=*/true);

if (filter_conditions.hasValue() && multi_stage_lm_consumed_filter_conditions)
{
    dag_context.addOperatorProfileInfos(
        filter_conditions.executor_id,
        group_builder.getCurProfileInfos(),
        /*is_append=*/true);
}
```

Sharing the same `OperatorProfileInfo` alone would give TableScan and Selection identical `actRows` values. A row-count override lets each executor report the appropriate count.

- `MultiStageLateMaterializationRuntimeStats::stage0_output_rows` counts rows that pass the Stage 0 pushed-down filters.
- `MultiStageLateMaterializationRuntimeStats::stage1_output_rows` counts rows that pass the residual filters.
- `MultiStageLateMaterializationRuntimeStats::final_rest_input_rows` counts logical rows that need final materialization. Without Running Local TopN this equals the number of rows that pass the residual filters. With TopN it includes candidates and rows that bypass pruning after the stream disables it.
- `DAGContext` maintains a mapping from `executor_id` to `rows_override`.
- `ExecutorStatistics::collectRuntimeDetail()` aggregates the original profile and applies the override, if present, only to `base.rows`.

The override still reports `actRows` through `ExecutorExecutionSummary.num_produced_rows`. The new `TiFlashScanContext.multi_stage_late_materialization` field carries physical read statistics by stage and logical filtering statistics.

- TableScan `actRows` reports the Stage 0 output count.
- Selection `actRows` uses `final_rest_input_rows` to report the final MSLM candidate count. When Running Local TopN is enabled, the MSLM scan context records the number of rows that passed the residual predicates separately under `residual_filter`.
- Execution time, bytes, allocated bytes, and loops come from the shared scan pipeline profile. These metrics cannot be attributed precisely to individual executors.

This approach preserves Selection statistics without adding a synthetic operator or requiring the storage reader to maintain a separate, complete `OperatorProfileInfo`. It follows the approach used by the remote and null pipeline paths.

## Implementation plan

### A. Metadata and configuration

The pipeline scan must determine whether storage will evaluate the residual Selection.

- Identify eligible scans when building the pipeline TableScan. Check that all of the following hold.
  - `dt_enable_multi_stage_late_materialization >= 1`.
  - `filter_conditions.hasValue()` is true.
  - TableScan already has pushed-down filters.
  - `generated_column_infos` is empty.
  - `read_opts.keep_order == false`.
  - The column counts meet the eligibility thresholds.
- Add the TiFlash setting `dt_enable_multi_stage_late_materialization` and an internal flag such as `multi_stage_lm_enabled`. The setting disables MSLM at `0`, enables selection-only MSLM at `1`, and allows the TopN extension at `2` or higher. The default is `2`.
- Pass the residual filter conditions to the DeltaMerge read layer.
- Skip `executePushedDownFilter(...)` when `multi_stage_lm_enabled` is true.
- Register `group_builder.getCurProfileInfos()` under `filter_conditions.executor_id` as well.

Parameter passing, logging, profile registration, and eligibility checks can be implemented before changing the core read logic. Log whether MSLM is enabled, `stage1_filter_col_cnt`, `final_rest_col_cnt`, and the reason for disabling MSLM when applicable.

### B. Stage 1 filter expressions

Build the residual filter stage with the same expression semantics as Selection.

- Construct a Stage 1 `PushDownExecutor` or equivalent from `filter_conditions.conditions`.
- Reuse the semantics of `DAGExpressionAnalyzer::buildPushDownFilter`.
- Generate `before_where`, `filter_column_name`, `project_after_where`, and `stage1_filter_columns`.
- For a constant true predicate, use DirectMode or skip residual filtering.
- For a constant false predicate, return an empty block without reading the remaining output columns.
- Disable MSLM if an expression depends on a generated column placeholder.

Reuse the existing evaluator to keep predicate semantics consistent.

### C. The MSLM reader

The reader coordinates reads and block assembly across Stage 0, Stage 1, and the final stage. A dedicated reader limits the impact on existing late materialization.

```cpp
class MultiStageLateMaterializationBlockInputStream;
```

Extending `LateMaterializationBlockInputStream` is another option. The first version favors a separate implementation with the following members.

- `stage0_filter_stream` or the existing Stage 0 late materialization filter stream
- `stage1_filter_stream`
- `final_rest_stream`
- Expression actions for the residual filters
- Projection onto the final schema
- Optional Running Local TopN state and counters for adaptive disabling

The following pseudocode covers selection-only mode. The companion document describes the TopN extension.

```text
read():
  stage0_block, stage0_filter = read_stage0_filter()
  if empty:
    return empty

  stage1_block = read_with_optional_filter(stage1_filter_stream, stage0_filter)
  residual_filter = execute_residual_filters(stage1_block)

  residual_passed_rows = count_passed_rows(residual_filter)
  if residual_passed_rows == 0:
    skip final_rest_stream block
    continue with next stage0 block

  if residual_passed_rows < stage1_block.rows:
    combined_filter = compose(stage0_filter, residual_filter)
    rest_block = read_with_optional_filter(final_rest_stream, combined_filter)
    filterBlock(stage1_block, residual_filter)
    return hstack_and_project(stage1_block, rest_block)
  else:
    rest_block = read_with_optional_filter(final_rest_stream, stage0_filter)
    full_block = hstack_and_project(stage1_block, rest_block)
    filterBlock(full_block, residual_filter)
    return full_block
```

The reader must maintain the following invariants.

- `stage1_filter_stream` and `final_rest_stream` use the same segment snapshot, read ranges, and block boundaries as Stage 0.
- The filter passed to `readWithFilter` uses the original row positions of the underlying reader's current block.
- `residual_filter` applies only to the rows that passed Stage 0.
- In LateMode, pass `combined_filter` to the final reader.
- The two blocks must have the same number of rows before `hstack`.

### D. Per-block fallback and optional TopN

Choose the filter for the final read from the number of rows that pass in the current block. Avoid filtered reads when they are unlikely to save enough work.

- Skip the final block if no rows pass the residual filter. Use DirectMode if all pass and LateMode if some pass.
- Use `readWithOptionalFilter` for both Stage 1 and the final stage. If some rows pass and fewer than `DEFAULT_MERGE_BLOCK_SIZE * 2` rows are rejected, read the full block and filter in memory.
- Do not sample residual selectivity or use a 50% threshold to select a long-term read mode.
- If `dt_enable_multi_stage_late_materialization >= 2` and the query qualifies for TopN, apply Running Local TopN after residual filtering. Use the candidate ratio to decide whether to disable pruning for subsequent blocks.

### E. Runtime statistics and observability

TiDB must show a Selection execution summary. TableScan and Selection must report the Stage 0 output count and the final MSLM candidate count, respectively. TiFlash logs should show the per-block mode decisions and whether Running Local TopN disabled pruning.

- In the pipeline path of `DAGStorageInterpreter::executeImpl(PipelineExecGroupBuilder & group_builder)`, skip `executePushedDownFilter(...)` if MSLM consumed `filter_conditions`. Call `dag_context.addOperatorProfileInfos(filter_conditions.executor_id, group_builder.getCurProfileInfos(), true)`.
- Create `MultiStageLateMaterializationRuntimeStats` in `DAGStorageInterpreter::generateSelectQueryInfos()`.
  - Point the TableScan executor's row-count override at `stage0_output_rows`.
  - Point the Selection executor's override at `final_rest_input_rows`.
- In `MultiStageLateMaterializationBlockInputStream`, accumulate the following counts.
  - Add `effective_stage0_filter.passed_count` to `stage0_output_rows`.
  - Add `residual_passed_rows` to `stage1_output_rows`.
  - Add TopN candidates or bypassed rows to `final_rest_input_rows`. Without TopN, add all rows that passed the residual filters.
- Apply the row-count override only to `base.rows` in `ExecutorStatistics::collectRuntimeDetail()`.
- Include the following information in the execution summary log and scan context.
  - Whether MSLM ran and the statistics for each stage
  - Input, selected, and filtered row counts for both pushed-down and residual filters
  - `final_rest_input_rows`
  - Input, selected, bypassed, and filtered row counts for Running Local TopN, along with its adaptive disabling statistics
  - `late_mode_blocks` and `direct_mode_blocks`, both counted by Stage 1 input block, regardless of how many output blocks the reader produces

Additional profile information can follow in a later version.

### F. Testing and performance validation

Verify correctness, measure the benefits, and bound the risk of regressions using the following test plan.

## Test plan

### Unit tests

Add or extend DeltaMerge late materialization gtests to cover these cases.

- Rows pass both the Stage 0 and residual filters.
- Some rows pass Stage 0 and the residual filter rejects all of them.
- Some rows pass Stage 0 and the residual filter accepts all of them.
- The residual filter accepts a subset and the reader enters LateMode. Cover rejection rates both above and below 50%.
- Test both sides of the `DEFAULT_MERGE_BLOCK_SIZE * 2` threshold for rejected rows. Verify filtered reads and full reads followed by in-memory filtering.
- Exercise warmup, observation, and permanent disabling of Running Local TopN within a stream.
- Stage 1 filter columns also appear in the output.
- Stage 1 and Stage 0 filter columns overlap.
- Residual predicates include NULL checks, casts, or time values sensitive to the time zone.
- The filter is constant true or constant false.
- Generated columns disable MSLM.

Verify that results match an ordinary TableScan followed by Selection. Check the block schema and column order against the original pipeline output. Verify the mapping between `combined_filter` and `residual_filter` and check that the rows align after `hstack`.

### Full-stack tests

Add SQL tests for wide projections with some predicates pushed into TableScan and others left in Selection. Verify that `EXPLAIN ANALYZE` still shows a Selection execution summary and that results match those with MSLM disabled. Check that queries with generated columns or `keep_order` do not use MSLM.

### Benchmarks

Benchmark wide tables across the following dimensions.

| Parameter | Values |
| --- | --- |
| Output column count | 8, 16, 28, 64 |
| Percentage of rows rejected by residual filters | 10%, 30%, 50%, 70%, 90% |
| Page cache | Warm, cold |
| Query shape | LIMIT/TopN queries and queries without TopN |

Track `dtfile.data_scanned_rows`, `dtfile.tot_read`, `lm_skip_rows`, and execution time for TableScan and Selection. Measure the extra CPU and `hstack` costs in DirectMode and the reduction in disk reads in LateMode.

## Risks

### Performance regressions

When residual filters reject few rows, split reads and `hstack` may cost more than MSLM saves. The reader chooses between full and filtered reads per block. It has no long-term fallback based on residual selectivity, and even DirectMode pays the cost of split reads.

- Require substantially more remaining output columns than Stage 1 filter columns.
- Read the whole block and filter in memory when fewer than `DEFAULT_MERGE_BLOCK_SIZE * 2` rows are rejected.
- Disable Running Local TopN adaptively when it saves too little. This cannot recover the entire cost of reading extra columns.
- Benchmark predicates that reject few rows, varying column widths and cache state.
- Exclude complex cases such as generated columns and `keep_order` from the first version.

### Incorrect filter coordinates

`stage0_filter` indexes the original block. `residual_filter` indexes the Stage 0 output. The final reader needs a filter in the original block's coordinates.

Use an explicit `compose(stage0_filter, residual_filter)` helper. Test sparse, all-true, all-false, and alternating bitmaps. After each composition, assert that the helper consumed every entry in the residual filter.

### Inconsistent expression semantics

A separate Stage 1 evaluator could diverge from ordinary Selection on casts, time zones, collations, and NULLs. Reuse `DAGExpressionAnalyzer` and the existing Selection expression actions. Avoid hand-written predicate evaluation and exclude generated columns from the first version.

### Limited precision of runtime statistics

Selection and TableScan may share the same profile, so their execution summaries cannot attribute time, bytes, and loops independently.

The first version guarantees a Selection summary and separate `actRows` values for the Stage 0 output and final MSLM candidates. If finer accounting becomes necessary, the MSLM reader could maintain a separate synthetic `OperatorProfileInfo`.

## Alternatives

### Push TopN into storage

TableScan could read just the sort and filter columns, compute the final TopN, then fetch wide columns for the winning rows. In principle, this would reduce the final reads to the number of rows specified by LIMIT and maximize the savings for wide `ORDER BY ... LIMIT` queries.

This approach requires merging TopN results across storage threads and retaining row references or supporting a second read. It could introduce a pipeline barrier and would substantially complicate correctness and scheduling.

The current Running Local TopN extension maintains candidates per stream. It needs neither a cross-thread merge nor a reread of earlier rows. The upper TopN executor produces the final result.

### Enable `force_push_down_all_filters_to_scan`

Pushing every predicate into the scan lets TiFlash filter rows earlier. However, the reader must fetch every filter column before late materialization. This can amplify reads when filter columns are wide or the predicates eliminate few rows. It also leaves no separate read stage for residual filter columns before the final output columns. The first version does not use this approach.

### Introduce `full_stream`

An alternative would sample residual selectivity and switch to a `full_stream` when the savings are small. That stream would read all columns together and then apply the residual filters. This would bring DirectMode closest to the original execution path.

The reader would have to maintain another stream, align it with the current segment and block, and account for the data already read during sampling. The first version keeps split reads in DirectMode, reads the remaining columns with `stage0_filter`, and applies the residual filter in memory.

### Reuse the Stage 0 block across stages

Keeping the Stage 0 columns for Stage 1 would reduce repeated reads of filter columns. It would also require retaining blocks and offsets across stages and tracking row alignment. Stage 0 filter columns tend to be narrow and may already be cached, so the expected savings are small. The first version lets Stage 1 reread any columns it needs.

## Open questions

- Should the reader sample residual selectivity and support a long-term fallback?
- Should TiFlash expose the adaptive parameters for Running Local TopN as settings?
- Should TiDB display the per-stage statistics from the MSLM scan context?
- Should the TiDB planner account for MSLM and show it more explicitly in EXPLAIN?
- Should a future version support generated columns?
- Should Running Local TopN evolve into a global storage TopN or support fetching the final columns by row reference?
