# Running Local TopN for multi-stage late materialization in TiFlash

- Author: xufei
- Discussion PR: [#11005](https://github.com/pingcap/tiflash/pull/11005), [master port #11381](https://github.com/pingcap/tiflash/pull/11381)
- Tracking Issue: [#11003](https://github.com/pingcap/tiflash/issues/11003)

Running Local TopN extends [multi-stage late materialization for Selection](2026-07-25-multi-stage-late-materialization.md) (MSLM). The UInt64 setting `dt_enable_multi_stage_late_materialization` defaults to `2`. A value of `0` disables MSLM, `1` enables selection-only mode, and `2` or higher allows this extension. The scan statistics use the protocol added in [pingcap/tipb#442](https://github.com/pingcap/tipb/pull/442).

## Table of contents

- [Background](#background)
- [Goals](#goals)
- [Non-goals](#non-goals)
- [Scope of the first version](#scope-of-the-first-version)
- [Design overview](#design-overview)
- [Correctness](#correctness)
- [Execution](#execution)
  - [Mapping ORDER BY columns](#mapping-order-by-columns)
- [Running Local TopN state](#running-local-topn-state)
- [Filter coordinates](#filter-coordinates)
- [Eligibility](#eligibility)
- [Observability](#observability)
- [Implementation plan](#implementation-plan)
- [Test plan](#test-plan)
- [Performance evaluation](#performance-evaluation)
- [Risks](#risks)
- [Alternatives](#alternatives)
- [Open questions](#open-questions)

## Background

TiFlash MSLM evaluates the residual Selection above TableScan inside the DeltaMerge scan. It reads a small set of filter columns first and defers the remaining output columns until it knows which rows pass.

Queries with a small limit offer another opportunity to reduce reads.

```sql
SELECT payload_cols
FROM t
WHERE selection_pred
ORDER BY order_key
LIMIT k;
```

If `payload_cols` is wide and `ORDER BY ... LIMIT` needs only a few rows, TiFlash could read the filter and sort columns first, identify TopN candidates, and fetch the payload columns only for those candidates.

Ideally, storage could fetch the remaining columns later by candidate row ID. DeltaMerge does not yet support that operation. Running Local TopN works within the existing MSLM model, where the streams advance one block at a time in lockstep. Each MSLM stream maintains its own TopN and produces a candidate filter for the current block. That filter reduces reads of the remaining output columns.

## Goals

Reduce the cost of reading the remaining columns for `TopN + Selection + TableScan` without requiring lookups by candidate row ID.

- Reuse MSLM and the existing block-level `read`, `skip`, and `readWithFilter` operations in DeltaMerge.
- Read the residual filter and sort columns in Stage 1.
- Maintain Running Local TopN state in each MSLM stream.
- Generate a candidate filter for the current block from that state.
- Combine the candidate filter with the filter used for the final read.
- Keep the upper TopN executor responsible for the global result.

## Non-goals

The first version excludes the following changes.

- Random reads of the remaining columns by candidate row ID.
- Removing or replacing the upper TopN executor.
- A global TopN merge across streams inside storage.
- Complex ORDER BY expressions.
- Pushing TopN through joins, aggregations, windows, or other operators that can change row counts.
- Supporting `TopN + TableScan` plans outside the existing MSLM path, including scans without pushed-down predicates or without a residual Selection.
- Supporting the legacy DAG executor outside pipeline mode.
- Choosing exactly the same physical rows as the unoptimized path when ORDER BY keys tie.

## Scope of the first version

A scan must already qualify for MSLM. TableScan must have pushed-down filters for Stage 0 and a residual Selection for Stage 1. The TopN extension has these additional constraints.

- Each `ORDER BY` item must be a plain column. The TiPB `ByItem.expr` must be a direct `ColumnRef`.
- TiDB must be able to push down a constant TopN limit. TiDB incorporates the SQL `OFFSET` into TiPB `TopN.limit`.
- The TiPB plan must be a single-table `TopN -> Selection -> TableScan`. The TiFlash physical planner must have folded Selection into `PhysicalTableScan::filter_conditions`. The resulting pattern is `PhysicalTopN -> PhysicalTableScan(with filter_conditions and pushed_down_filters)`.
- The first version stops at a separate `PhysicalFilter`. A remaining `PhysicalFilter -> PhysicalTableScan` means the residual Selection falls outside the current Stage 1 path, so the scan cannot use the TopN extension.

The upper TopN stays in the plan. Storage uses the candidate filter only to reduce the final reads.

Two possible extensions would broaden the scope.

1. Support `TopN -> TableScan` with pushed-down filters but no residual Selection. This requires making the residual filter optional and reading only sort columns in Stage 1.
2. Support `TopN -> TableScan` without any filters. This carries more implementation risk because the Stage 1 sort column stream would have to drive block advancement in place of the filter stream.

The local heap uses the limit supplied by TiPB.

```text
K = tipb.TopN.limit
```

For SQL `LIMIT offset, count`, TiDB sets `PhysicalTopN.Count` to `offset + count` before pushing down TopN. TiFlash needs no further offset adjustment.

## Design overview

Selection-only MSLM reads a block as follows.

```text
Stage 0:
  Read the pushed-down filter columns
  Evaluate the pushed-down filters
  Produce stage0_filter

Stage 1:
  Read the residual filter columns using stage0_filter
  Evaluate the residual filters
  Produce residual_filter

Final:
  Read the remaining output columns using stage0_filter and residual_filter
```

Running Local TopN adds sort columns and candidate pruning to Stage 1.

```text
Stage 0:
  Read the pushed-down filter columns
  Evaluate the pushed-down filters
  Produce stage0_filter

Stage 1:
  Read the residual filter and sort columns using stage0_filter
  Evaluate the residual filters
  Apply Running Local TopN
  Produce topn_candidate_filter

Final:
  Combine stage0_filter, residual_filter, and topn_candidate_filter
  Read the remaining output columns using the combined filter
```

`topn_candidate_filter` reduces the final reads. Because the upper TopN executor remains in the plan, storage can emit a superset of the global TopN.

Selection-only MSLM neither samples residual selectivity nor uses a 50% rejection threshold. With TopN enabled, the reader still decides how to read each block independently. It evaluates `residual_filter && topn_candidate_filter` for the Stage 1 rows.

- If no rows pass, skip the corresponding block in the final stream.
- If all rows pass, read the final stream directly with the Stage 0 filter.
- If some rows pass, map the Stage 1 filter back to the original Stage 0 row positions and use the combined filter for the final read.

`readWithOptionalFilter` applies the logical filter. For a partial match, it calls `readWithFilter()` only when at least `DEFAULT_MERGE_BLOCK_SIZE * 2` rows are rejected. Otherwise it reads the whole block and filters in memory. Disabling TopN pruning does not add sampling or a persistent DirectMode state to the residual Selection.

Running Local TopN adds I/O for the Stage 1 sort columns and CPU work for comparisons, heap maintenance, and filter composition. If it saves few final reads, those costs can cause a regression. Each stream can therefore disable pruning for the rest of its lifetime.

```text
Start with Running Local TopN enabled
Build the initial TopN state during warmup
After warmup, accumulate adaptive_post_warmup_input_rows
  and adaptive_post_warmup_candidate_rows
Once the input count reaches the observation threshold:
  If the candidate-to-input ratio is too high:
    Disable TopN filtering for subsequent blocks
    Use only the residual filter after Stage 0 for subsequent final reads
    Keep TopN filtering disabled for the rest of the stream
```

This decision only affects performance. Once pruning stops, the stream emits more rows that passed the residual Selection. The upper TopN still receives enough candidates to produce a valid global result.

The Stage 1 schema is fixed when the stream is built. Disabling pruning saves comparisons, heap maintenance, and candidate filter processing, but the stream still reads the sort columns in that schema. Static eligibility checks must rule out cases where the extra sort columns would clearly cost too much to read.

## Correctness

### Local TopK covers global TopK

In the absence of ties, every row `r` in the global TopK belongs to the local TopK of its stream.

Suppose `r` were outside that local TopK. At least K rows in its stream would rank ahead of `r` under the same comparator. Those rows would also rank ahead of `r` globally, contradicting the assumption that `r` belongs to the global TopK. This gives the following inclusion for distinct keys.

```text
global TopK subset union(each stream local TopK)
```

With ties, different execution paths may choose different physical rows with the same sort key. A stream with at least K rows must emit at least K candidates whose keys are no worse than its Kth key. A stream with fewer than K rows emits them all. The union then contains enough rows with keys no worse than the global Kth key for the upper TopN to return a valid result under SQL tie semantics.

Keeping the upper global TopN executor makes this candidate coverage sufficient for correctness.

### Streaming produces a superset

An MSLM stream cannot retract rows it has already emitted. As it processes later blocks, better rows can displace earlier candidates from the local TopK. The upper TopN sorts the candidates and removes any that fall outside the global TopK.

The stream can therefore emit more than K rows while still satisfying the following condition.

```text
candidates emitted by the stream include the final local TopK
```

### A skipped row cannot improve its rank

Once the heap is full, the stream can skip a row whose key is no better than the worst key in the heap. Every subsequent row adds competition. None can improve the skipped row's rank.

For a tie with the worst entry in a full heap, the first version keeps the existing entry and skips the new row. This prevents a large number of ties from inflating the candidate set and the final reads. Different plans may select different physical rows among ties. SQL permits this when `ORDER BY` omits a complete tie-breaker.

## Execution

### Recognizing the plan

When building the TableScan pipeline, TiFlash looks for the following pattern.

```text
TopN
  |
Selection
  |
TableScan
```

A matching plan supplies an MSLM TopN description.

```text
struct MSLMTopNDescription
{
    SortDescription storage_sort_description;
    UInt64 topk; // tipb.TopN.limit
    ColumnDefines order_by_columns;
};
```

In the first version, `order_by_columns` contains only plain columns. The reader builds no expression actions for complex sort keys.

`PhysicalTopN` attempts to build this description only when its immediate child is `PhysicalTableScan`. A `PhysicalFilter`, Projection, Join, Aggregation, Window, or any other child disables the optimization. The upper `PhysicalTopN` remains responsible for the final result. Storage uses the description only to reduce reads of the remaining columns.

Given a TiPB DAG with one `TopN -> Selection -> TableScan` chain, the TiFlash physical planner first tries to fold Selection into `PhysicalTableScan::filter_conditions`. The first version recognizes the resulting physical plan shown below.

```text
PhysicalTopN
  |
PhysicalTableScan(with filter_conditions and pushed_down_filters)
```

For a single `Selection -> TableScan` pair, the planner stores the residual `Selection` in `filter_conditions`. If the child is a different operator or the scan already has `filter_conditions`, the planner retains an ordinary `PhysicalFilter`. The first version excludes that case.

The two sets of conditions serve different purposes, and the first version requires both.

- TiPB `TableScan.pushed_down_filter_conditions` supplies the Stage 0 pushed-down filters.
- `PhysicalTableScan::filter_conditions` supplies the Stage 1 residual Selection.

### Mapping ORDER BY columns

Even plain sort columns need an explicit mapping from TopN to DeltaMerge.

`PhysicalTopN` takes `SortDescription.column_name` from its child schema. DeltaMerge uses `ColumnDefine.name` in the Stage 1 block. Schema projection, special column names, and casts after TableScan can make a name lookup inconsistent with the storage header.

The first version resolves each column by ID.

```text
Require tipb::ByItem.expr() to be a ColumnRef
  -> Decode the ColumnRef index
  -> Read table_scan.getColumns()[index].id
  -> Find the ColumnDefine by ID in columns_to_read or the table column definitions
  -> Add the ColumnDefine to the Stage 1 columns
  -> When initializing RunningLocalTopN, locate the Stage 1 position by ID
     and build a typed comparator descriptor
```

`MultiStageLateMaterializationTopNDescription::order_by_columns` stores the storage column ID and sort direction. It needs no names from the TopN child schema. `RunningLocalTopN` uses each ID to bind the column's position and type in the actual Stage 1 schema.

Both the union for Stage 1 and the subtraction for the final read must deduplicate columns by `ColumnID`.

```text
stage1_columns = residual_filter_columns union order_by_columns
final_rest_columns = final_columns_to_read - stage1_columns
```

Stage 1 reads a sort column only once even if a residual filter also needs it. If a sort column belongs to the output, exclude it from the final read to avoid reading it twice.

A `TopN -> TableScan` plan without a residual Selection would require the sort columns to drive the candidate read. The first version excludes these plans. The optional `residual_filter` in the scan context leaves room for this extension.

Storage must compare even plain columns exactly as the upper TopN does. The conservative eligibility check rejects an item if any of these conditions holds.

- Its expression is anything other than a direct `ColumnRef`.
- It refers to a generated column or the virtual `_tidb_tid` column.
- A cast after TableScan is needed to produce the value that the upper TopN compares.
- It is a variable-length string for which the collator and memory bound for owned keys have yet to be established.
- Its type falls outside the supported set.

The first version supports integer, decimal, date, datetime, and floating-point types. It excludes the following types.

- `String`, `FixedString`, and `Bytes` require collation handling and a bound on owned key memory.
- `Timestamp` usually requires a time zone cast after TableScan, so the stored value can differ from the value compared by the upper TopN.
- `Time` and `Duration` require confirmation that the underlying comparison representation matches the upper TopN exactly.
- Other unsupported types include JSON, Enum, Set, Bit, Vector, Array, Tuple, and Map.

### Stage 1 column set

With the TopN extension enabled, Stage 1 reads the following set.

```text
stage1_columns = residual_filter_columns union order_by_columns
```

Deduplicate any sort column that is also a residual filter column. A sort column that belongs to the output can be read early in Stage 1 and reused. Remove it from the remaining output columns.

### Processing a block

Each `MultiStageLateMaterializationBlockInputStream` owns a local TopN heap. For each block, the reader proceeds as follows.

1. Read the pushed-down filter columns in Stage 0 and produce `stage0_filter`.
2. Use `stage0_filter` to read `stage1_columns`.
3. Evaluate the residual predicates to produce `residual_filter`.
4. Determine the sort key for each row that passed the residual filters.
5. Update the local TopN heap using that key.
6. Produce `topn_candidate_filter` for the current block.
7. Use the combined filter to read the remaining output columns.
8. Combine the Stage 1 columns and the remaining columns with `hstack`.
9. Let the upper TopN executor compute the global TopN.

The following pseudocode shows where the reader can skip a block.

```text
for each stage0 block:
    stage0_filter = execute_stage0_filter(block)
    if stage0_filter passes no rows:
        skip stage1 stream
        skip final_rest stream
        continue

    stage1_block = read stage1 columns with stage0_filter
    residual_filter = execute_residual_filter(stage1_block)
    if residual_filter passes no rows:
        skip final_rest stream
        continue

    topn_candidate_filter = running_topn.update(stage1_block, residual_filter)
    if topn_candidate_filter passes no rows:
        skip final_rest stream
        continue

    combined_filter = compose(stage0_filter, residual_filter, topn_candidate_filter)
    final_rest_block = read final_rest columns with combined_filter
    stage1_block = filter stage1_block by residual_filter && topn_candidate_filter
    return hstack(stage1_block, final_rest_block)
```

### Eviction within the current block

A row can enter the heap and then lose its place to a better row in the same block. The reader can still clear the evicted row's bit in the current candidate filter. Once the reader has emitted a block, it cannot retract any of its rows. The upper TopN handles those extra candidates.

A heap entry holds only a key and enough information to identify a row in the current block. It must never retain a `Block` or a column reference.

```text
struct HeapEntry
{
    OwnedSortKey key;
    UInt64 block_sequence;
    UInt32 row_index_in_stage1_block;
};
```

`block_sequence` identifies whether the evicted entry belongs to the current block. `row_index_in_stage1_block` is valid only in that case.

- For the current block, set `topn_candidate_filter[row_index_in_stage1_block]` to false. This avoids reading the remaining columns for the evicted row.
- For an earlier block, leave the output unchanged. The upper TopN has already received that candidate.

### Heap memory usage

Storing `{Block, row_id}` or a reference to column memory in a heap entry would keep past blocks alive and let memory usage grow throughout the scan. Each entry owns a copy of just the key needed for sorting.

```text
heap memory = O(topk * order_key_size)
current block filter memory = O(current_block_rows)
```

The heap retains no earlier blocks, row payloads, column references, or row locators for a second read. Once an MSLM stream passes a candidate to the upper TopN, it no longer needs to keep the row. Eviction releases only the owned sort key.

For the types supported in the first version, an owned key copies only fixed-size values and NULL flags. Variable-length keys such as strings can consume substantial memory and require collation handling. The first version excludes variable-length sort columns. Future support could use a per-stream memory limit or owned collation keys.

If a future implementation hits a memory limit, the stream should fall back to selection-only MSLM.

```text
Stop producing TopN candidate filters for subsequent blocks.
Read the remaining columns using the existing MSLM logic.
Keep the upper TopN executor to produce the correct final result.
```

Ties must also respect the memory and I/O bounds. The heap holds at most `topk` entries. Once it is full, a row tied with the worst entry stays out of the heap and the current block's candidate set. This prevents ties from inflating the candidate count, at the cost of potentially choosing different physical rows across execution paths.

## Running Local TopN state

Each MSLM stream maintains its own state.

```text
class RunningLocalTopN
{
public:
    Filter update(const Block & stage1_block, const FilterPtr & residual_filter);

private:
    UInt64 topk;
    std::vector<SortKeyColumnDesc> sort_key_columns;
    PriorityQueue<HeapEntry> heap; // heap top is current worst candidate
    UInt64 current_block_sequence;
};
```

The heap holds at most `topk` entries. The optimization is disabled if `topk` exceeds the upper bound in the [eligibility rules](#eligibility).

The comparator must agree with the upper TopN's comparator. Restricting the first version to plain sort columns reduces the risk of a mismatch.

Heap entries need a row locator only for eviction within the current block. Evicting an entry from an earlier block releases its key without accessing the block.

### Sort key representation

TiFlash's existing sort path compares column values directly with `IColumn::compareAt()` or typed comparisons. An order-preserving byte encoding would need to reproduce ordering for signed integers, floating-point values, NaNs, descending keys, NULLs, and decimals. The first version avoids the correctness risks of introducing such an encoding.

The general-purpose `Field` variant owns its data but also supports types such as String, Array, and Tuple. Its size and generic extraction path add overhead, and floating-point NaN comparisons need special handling. A narrower typed key keeps the cost of the per-row path low.

```text
static constexpr size_t max_sort_key_columns = 4;

enum class SortKeyKind
{
    Int64,
    UInt64,
    Float32,
    Float64,
    Decimal32,
    Decimal64,
    Decimal128,
    Decimal256,
    Date,
    DateTime,
};

struct SortKeyField
{
    bool is_null;
    SortKeyKind kind;
    TypedFixedSizeValue value;
};

struct OwnedSortKey
{
    std::array<SortKeyField, max_sort_key_columns> fields;
    size_t size;
};
```

`TypedFixedSizeValue` represents storage for the supported fixed-size values. The implementation can use a union or another fixed-size typed representation. It does not need to support String, Array, or Tuple.

`RunningLocalTopN` is a non-template class. During initialization, each sort column gets a descriptor with a typed extractor and comparator.

```text
struct SortKeyColumnDesc
{
    ColumnID column_id;
    size_t column_pos;
    SortKeyKind kind;
    int direction;

    extract_owned(column, row, SortKeyField &);
    compare_owned(SortKeyField, SortKeyField);
    compare_column_with_owned(column, row, SortKeyField);
};
```

Templates generate only the type-specific extractors and comparators. One `OwnedSortKey` can then hold columns of different types without making `RunningLocalTopN` or `SortKeyField` a template.

### Comparison semantics

All supported types follow the same NULL ordering.

```text
NULL is minimum before applying direction.
ASC  -> NULL first
DESC -> NULL last
```

For non-NULL values, the comparison depends on the column type.

- Compare the underlying integers for integer, date, and datetime columns.
- Compare the underlying decimal values directly. Both operands come from the same column and share a decimal type and scale.
- Use the existing TiFlash `CompareHelper<Float32/Float64>::compare(..., nan_direction_hint=-1)` semantics for floating-point values so that NaNs sort consistently with the upper TopN.

For each field, compute the comparison result before applying the sort direction, then multiply it by `SortKeyColumnDesc::direction`. For a multi-column ORDER BY, compare fields in order and stop at the first nonzero result.

### Lazy materialization of owned keys

During `update()`, the reader can compare the current row directly against an owned key using the sort columns in `stage1_block`. It constructs an `OwnedSortKey` only when a row enters the heap. This avoids copying keys for rows that pass the residual filters but cannot enter the local TopK.

Collect the sort column pointers from `stage1_block` once before processing the block.

```text
sort_columns[i] = stage1_block.getByPosition(desc[i].column_pos).column.get()
```

The per-row path uses these `IColumn *` pointers directly, avoiding a lookup by name or position in `Block` for every comparison.

```text
compareRowWithOwnedKey(sort_columns, row, heap.worst().key)
materializeOwnedKey(sort_columns, row)
```

Only comparisons inside `update()` can read the current block directly. The heap stores owned keys and never retains a `Block`, an `IColumn *`, or a reference to an earlier row.

If a better row in the same block evicts an entry, use `block_sequence` and `row_index_in_stage1_block` to clear that entry's bit in `topn_candidate_filter`. Entries from earlier blocks have already reached the upper TopN and cannot be retracted.

## Filter coordinates

The filter bitmaps use two different sets of row positions.

| Filter | Row positions |
| --- | --- |
| `stage0_filter` | Original Stage 0 block |
| `residual_filter` | Stage 1 block, which contains only rows that passed Stage 0 |
| `topn_candidate_filter` | Stage 1 block |
| `combined_filter` | Original Stage 0 block, for reading the remaining output columns |

First combine the two filters that use Stage 1 positions. Then map the result back to the original block.

```text
stage1_final_filter = residual_filter && topn_candidate_filter
combined_filter = compose(stage0_filter, stage1_final_filter)
```

- If `stage0_filter` is `nullptr`, every row passed Stage 0. The reader can construct `combined_filter` directly from `stage1_final_filter`.
- If every row passes `stage1_final_filter`, use the existing MSLM read path.
- If no row passes `stage1_final_filter`, skip the corresponding block in the final stream.

## Eligibility

The first version requires all of the following conditions.

- `dt_enable_multi_stage_late_materialization >= 2` and the query already qualifies for MSLM.
- The immediate child of TopN is a single-table `PhysicalTableScan` with both residual `filter_conditions` and TableScan pushed-down filters.
- The upper TopN executor remains in the plan to produce the final result.
- TiPB `TopN.limit` includes the SQL offset and falls within the supported range.
- Stage 0 or Stage 1 evaluates every Selection predicate that precedes TopN.
- Each ORDER BY item is a plain column referenced by a direct `ColumnRef`.
- The `ColumnRef` index resolves to a column ID in `table_scan.getColumns()`, and that ID resolves to a DeltaMerge `ColumnDefine`.
- No sort column needs an extra cast after TableScan.
- Every sort column has a supported integer, decimal, date, datetime, or floating-point type and can join the Stage 1 column set.
- The number of sort columns stays within the limit, and enough output columns remain to meet the MSLM width thresholds.

The implementation uses the following thresholds.

```text
1 <= topk <= 2048
1 <= order_by_column_count <= 4
final_rest_col_cnt >= 10
final_rest_col_cnt >= 2 * merged_stage1_col_cnt
runtime adaptive warmup rows >= max(topk * 4, 8192)
after warmup, check only when adaptive_post_warmup_input_rows >= max(topk * 4, 8192)
after warmup, disable if adaptive_post_warmup_candidate_rows / adaptive_post_warmup_input_rows >= 0.7
```

`merged_stage1_col_cnt` counts the union of residual filter and sort columns, with duplicates removed. Recheck the width of the remaining output after adding the sort columns. If the check fails, fall back to selection-only MSLM. The base mode still requires the number of residual filter columns to be in `[1, 10]`. Benchmarks can inform future threshold adjustments.

The following cases disable the TopN extension.

- An ORDER BY expression is more complex than a plain column reference, cannot be mapped to storage by ID, requires a cast after TableScan, or depends on a generated column.
- A sort column has an unsupported type such as String, FixedString, Timestamp, Time, Duration, JSON, Enum, Set, Bit, Vector, Array, Tuple, or Map.
- A large offset puts the TopN limit outside the supported range.
- A Selection before TopN cannot run inside MSLM. In particular, a `PhysicalFilter` child means the planner could not fold the residual Selection into `PhysicalTableScan::filter_conditions`.
- The query lacks a residual Selection or TableScan pushed-down filters.
- The query requires preserving storage order in a way that conflicts with the existing MSLM restrictions.
- TopN sits above a join, aggregation, window, or similar operator.

## Observability

`EXPLAIN ANALYZE` reports `actRows` for each executor as follows.

| Executor | Rows counted |
| --- | --- |
| TableScan | Rows that pass the Stage 0 pushed-down filters |
| Selection without Running Local TopN | Rows that pass the residual Selection |
| Selection with Running Local TopN | Rows for which MSLM needs to materialize the remaining output columns |

The TiFlash scan context reports internal MSLM statistics. Single-stage late materialization keeps its existing fields and their original meanings.

- `lm_skip_rows`
- `dmfile_lm_filter_scanned_rows`
- `dmfile_lm_filter_skipped_rows`

MSLM uses a dedicated `multi_stage_late_materialization` context in `TiFlashScanContext`. This keeps the two sets of statistics separate.

The following TiPB sketch shows the structure of the new context.

```proto
message TiFlashScanContext {
    // Existing fields unchanged.
    optional uint64 dmfile_lm_filter_scanned_rows = 33;
    optional uint64 dmfile_lm_filter_skipped_rows = 34;

    // Only set when multi-stage late materialization is enabled.
    optional TiFlashMultiStageLateMaterializationScanContext multi_stage_late_materialization = 35;

    // Existing vector index fields unchanged.
    optional uint64 total_vector_idx_load_from_s3 = 100;
    // ...
}

message TiFlashMultiStageLateMaterializationScanContext {
    optional uint64 streams = 1;
    optional uint64 late_mode_blocks = 2;
    optional uint64 direct_mode_blocks = 3;

    // Physical read stages. These fields describe DMFile/storage read cost only.
    optional TiFlashMSLMReadStageContext pushed_filter_read = 10;
    optional TiFlashMSLMReadStageContext candidate_read = 11;
    optional TiFlashMSLMReadStageContext final_rest_read = 12;

    // Logical row reducers. Each reducer is independently optional.
    optional TiFlashMSLMFilterContext pushed_filter = 20;
    optional TiFlashMSLMFilterContext residual_filter = 21;
    optional TiFlashMSLMRunningTopNContext running_topn = 22;

    // Logical rows that actually need final-rest materialization.
    optional uint64 final_rest_input_rows = 30;
}

message TiFlashMSLMReadStageContext {
    optional uint64 dmfile_scanned_rows = 1;
    optional uint64 dmfile_skipped_rows = 2;
    optional uint64 read_bytes = 3;
    optional uint64 read_time_ms = 4;
}

message TiFlashMSLMFilterContext {
    optional uint64 input_rows = 1;
    optional uint64 selected_rows = 2;
    optional uint64 filtered_rows = 3;
}

message TiFlashMSLMRunningTopNContext {
    optional uint64 input_rows = 1;
    optional uint64 selected_rows = 2;
    optional uint64 bypass_rows = 3;
    optional uint64 filtered_rows = 4;
    optional uint64 heap_size_sum = 5;

    optional uint64 adaptive_warmup_rows = 10;
    optional uint64 adaptive_post_warmup_input_rows = 11;
    optional uint64 adaptive_post_warmup_candidate_rows = 12;
    optional uint64 adaptive_disabled_streams = 13;
}
```

### Logical row counts

`pushed_filter` describes the pushed-down filter. Populate it whenever MSLM has a pushed-down filter.

- `input_rows` counts logical rows entering the filter.
- `selected_rows` counts rows that pass and continue to the next MSLM stage.
- `filtered_rows` counts rows rejected by the filter.

`residual_filter` describes the residual Selection. Omit it when there is no residual filter. For example, `input_rows = 0` means the filter was present but received no rows.

- `input_rows` counts rows entering the residual filter. In the current implementation, it usually equals `pushed_filter.selected_rows`.
- `selected_rows` counts rows that pass and proceed to TopN or the final read.
- `filtered_rows` counts rows rejected by the residual filter.

Both filters satisfy the same identity.

```text
filter.input_rows = filter.selected_rows + filter.filtered_rows
```

`running_topn` describes Running Local TopN. Omit it when the stream has no local TopN.

- `input_rows` counts logical rows entering Running Local TopN.
- `selected_rows` counts candidates selected for the final read.
- `bypass_rows` counts rows that proceed directly to the final read after the stream disables pruning.
- `filtered_rows` counts rows pruned by Running Local TopN, which no longer need the remaining output columns.
- `heap_size_sum` sums heap sizes across all streams. It can differ from `selected_rows` because a stream can emit candidates that a later block displaces.

The TopN counts satisfy the following identity.

```text
running_topn.input_rows
  = running_topn.selected_rows
  + running_topn.bypass_rows
  + running_topn.filtered_rows
```

`final_rest_input_rows` counts logical rows that need final materialization. The number of rows that storage physically reads can be larger.

```text
with running_topn:
  final_rest_input_rows = running_topn.selected_rows + running_topn.bypass_rows

without running_topn and with residual_filter:
  final_rest_input_rows = residual_filter.selected_rows

without running_topn and without residual_filter:
  final_rest_input_rows = pushed_filter.selected_rows
```

A future TopN-driven scan without pushed-down predicates could omit both `pushed_filter` and `residual_filter`. In that case, `running_topn.input_rows` would count the candidates entering TopN. `final_rest_input_rows` would still equal `running_topn.selected_rows + running_topn.bypass_rows`.

### Physical read stages

Physical read stages measure storage costs. Logical input and output counts belong to the filters and TopN, so read stages omit `input_rows` and `output_rows`.

- `pushed_filter_read` measures reads of pushed-down filter columns.
- `candidate_read` measures reads needed to identify candidates for final materialization. The current implementation reads residual filter and sort columns. A future TopN-only path could read just the sort columns.
- `final_rest_read` measures reads of the remaining output columns.

Each stage reports four metrics.

| Metric | Meaning |
| --- | --- |
| `dmfile_scanned_rows` | Rows actually scanned by DMFile |
| `dmfile_skipped_rows` | Rows skipped by DMFile |
| `read_bytes` | Bytes read in this stage |
| `read_time_ms` | Time spent reading in this stage, in milliseconds |

Pack and block boundaries explain why the two final row counts can differ.

```text
final_rest_input_rows:
  logical rows that need final-rest materialization.

final_rest_read.dmfile_scanned_rows:
  physical rows scanned by DMFile for final-rest columns. It may be larger than
  final_rest_input_rows because of pack/block-level read amplification.
```

### Separate read tags

TiFlash uses separate read tags to keep MSLM reads out of the single-stage statistics.

```cpp
ReadTag::LMFilter              // existing single-stage LM filter read
ReadTag::MSLMPushedFilter      // MSLM pushed filter read
ReadTag::MSLMCandidate         // MSLM residual/order-by candidate read
ReadTag::MSLMFinalRest         // MSLM final rest read
```

`ReadTag::LMFilter` continues to populate the existing fields. `MSLMPushedFilter`, `MSLMCandidate`, and `MSLMFinalRest` populate only the new `multi_stage_late_materialization` context. All three MSLM tags still count as query reads for resource unit (RU) accounting.

On `master`, the segment scan computes the rough-set result once and shares it across stages. Each stage can reuse that result without loading it again. Only `MSLMPushedFilter` records `rs_dmfile_read_with_all`, preventing double counting in the candidate and final reads.

### Optional fields

Omit fields that are absent or inapplicable. Use `0` only when the stage or operation exists and the measured count is zero.

For example, a scan without a residual filter omits `residual_filter`.

```json
{
  "multi_stage_late_materialization": {
    "pushed_filter": {
      "input_rows": 1000000,
      "selected_rows": 120000,
      "filtered_rows": 880000
    },
    "final_rest_input_rows": 120000
  }
}
```

The following representation would incorrectly imply that a residual filter ran and received zero rows.

```json
{
  "multi_stage_late_materialization": {
    "residual_filter": {
      "input_rows": 0,
      "selected_rows": 0,
      "filtered_rows": 0
    }
  }
}
```

## Implementation plan

### Step 1. Document the scope and design the tests

- Define the scope of the first version.
- Design unit tests based on DAG requests.
- Cover ties, offsets, NULL ordering, and floating-point NaNs. Verify that unsupported strings and collations disable the optimization.

### Step 2. Recognize the plan and pass metadata

- When building `PhysicalTopN`, check whether its immediate child is a `PhysicalTableScan`.
- Require both residual `filter_conditions` and TableScan pushed-down filters.
- Stop at a `PhysicalFilter` or any other intervening node. The first version performs no traversal or rewrite through these nodes.
- Build the `MSLMTopNDescription`.
- Keep the upper TopN executor to preserve the semantics of the DAG.

### Step 3. Resolve ORDER BY references and build the Stage 1 column set

- Require a direct `ColumnRef` for every `ByItem.expr`.
- Use the `ColumnRef` index to look up `table_scan.getColumns()[index].id`, then find the corresponding `ColumnDefine`.
- Disable the extension if a storage column cannot be resolved by ID.
- Exclude generated columns, the virtual `_tidb_tid` column, and sort columns that require a cast after TableScan.
- Verify that each sort column has a supported type.
- Merge the sort columns into the Stage 1 column set by `ColumnID`.
- Exclude all Stage 1 columns from the final read by `ColumnID` to avoid duplicate reads.
- Bind each typed sort descriptor to the Stage 1 schema using the storage column ID.

### Step 4. Implement typed sort keys

- Implement fixed-size, typed `SortKeyField` and `OwnedSortKey` structures.
- Store the column position, direction, type, extractor, and comparator in `SortKeyColumnDesc`.
- Support integer, decimal, date, datetime, and floating-point types.
- Handle Nullable wrappers uniformly in the extractor and comparator. Require a supported nested type.
- Compare underlying integer values for integers, dates, and datetimes. Compare underlying decimal values directly for decimals.
- Use the existing `CompareHelper` semantics for floating-point NaNs.
- Exclude String, FixedString, and collation handling. Avoid order-preserving byte encodings and general-purpose `Field` heap keys.

### Step 5. Implement the state and algorithm for `RunningLocalTopN`

- Maintain a bounded TopK heap per stream with the worst current candidate at the top.
- Store only an owned key, the block sequence within the stream, and the row index in the current block in each entry.
- Collect sort column pointers once per block to avoid looking up columns in `Block` during each row comparison.
- Compare a row directly with an owned key. Materialize a new owned key only when the row enters the heap.
- Support ASC and DESC, NULL ordering, and the existing TiFlash comparison semantics.
- Generate `topn_candidate_filter` for the current block.
- When a better row evicts a candidate from the same block, clear the evicted candidate's bit.
- Leave candidates from earlier blocks in the output when their heap entries are evicted.

### Step 6. Integrate pruning with the final read

Apply Running Local TopN after residual filtering. Combine `residual_filter` and `topn_candidate_filter` and use the result to determine the final read.

- If no rows pass `residual_filter && topn_candidate_filter`, skip the corresponding block in the final stream.
- If all rows pass, read the final stream directly using the Stage 0 filter.
- If some rows pass, map the result back to the original Stage 0 coordinates and read the remaining output columns using the combined filter.

### Step 7. Add runtime statistics and diagnostics

- Keep the logical `input_rows`, `selected_rows`, and `filtered_rows` counters for both `pushed_filter` and `residual_filter`.
- Add the internal `final_rest_input_rows` counter for logical rows that need final materialization.
- Add `input_rows`, `selected_rows`, `bypass_rows`, `filtered_rows`, and `heap_size_sum` for Running Local TopN.
- Count streams that permanently disable pruning because the candidate ratio is too high.
- When Running Local TopN is enabled, override Selection `actRows` with `final_rest_input_rows` so `EXPLAIN ANALYZE` shows how many rows needed final materialization.
- Without Running Local TopN, keep Selection `actRows` equal to the number of rows that passed the residual Selection.
- Keep TableScan `actRows` equal to the output count of the pushed-down filters.
- Add `TiFlashScanContext.multi_stage_late_materialization`. Reserve the existing `lm_*` and `dmfile_lm_filter_*` fields for single-stage late materialization.
- At debug level, log the number of rows that passed the residual filters, the TopN counts for selected, bypassed, and filtered rows, the heap size, and whether the stream disabled pruning.

## Test plan

### Functional tests

- `ORDER BY c ASC LIMIT k`
- `ORDER BY c DESC LIMIT k`
- `ORDER BY c ASC LIMIT offset, count`
- `WHERE + ORDER BY + LIMIT` with both a Stage 0 pushed-down predicate and a Stage 1 residual predicate
- A sort column outside the final projection
- A sort column also used by the residual filters
- A sort column in the final output. Verify that the final read skips that column.
- Multiple blocks. Verify that the local TopN threshold tightens across blocks.
- Multiple concurrent streams. Verify that the upper TopN produces the correct final result.

### Correctness tests

- Compare results with the optimization disabled, including LIMIT/OFFSET and NULL ordering cases.
- For ties, verify that the result satisfies SQL ordering semantics.
- Cover cases where Stage 0, the residual filters, or TopN independently reject every row.
- Cover a TopN filter that accepts every row.
- Verify that a plain sort column maps to the storage column by ID independently of its name in the child schema.
- Verify that the extension is disabled when a sort column needs a cast after TableScan, when there is no residual Selection, or when TableScan has no pushed-down filters.

### Regression tests

- Run all existing MSLM tests.
- Verify that projection above TopN remains correct.
- With the extension enabled, check that residual Selection `actRows` in `EXPLAIN ANALYZE` reports `final_rest_input_rows`, the number of rows that need final materialization.
- Verify that ineligible queries follow the original path.

## Performance evaluation

Focus on wide tables with many cold payload columns, a small `LIMIT` where `topk` is much smaller than the number of rows per block, and a few narrow `ORDER BY` columns. Include data distributions that let the running threshold tighten quickly.

Compare three configurations.

1. MSLM disabled
2. Selection-only MSLM
3. MSLM with Running Local TopN

Measure query latency, rows read for the remaining output columns, DMFile bytes read, CPU time, and memory usage. Record `final_rest_input_rows` along with `running_topn.selected_rows`, `running_topn.bypass_rows`, and `running_topn.filtered_rows`.

## Risks

### Inconsistent comparisons

If storage and the upper TopN disagree on the order of two keys, pruning can discard a row that should appear in the result.

Restrict the first version to plain columns and reuse existing sort comparisons. Test ASC and DESC, NULLs, floating-point NaNs, decimals, dates, and datetimes. Add tests that verify the fallback for String, FixedString, and collations.

### Incorrect mapping of ORDER BY columns

Matching the TopN child schema to DeltaMerge by name can select the wrong column after TableScan projection, special column naming, or a cast after TableScan.

Require direct `ColumnRef` expressions. Resolve each index to `table_scan.getColumns()[index].id`. Use `ColumnID` and `ColumnDefine` for the Stage 1 union, subtraction from the final read, and storage sort descriptors. Disable the extension if any ID cannot be resolved.

### Applying TopN before Selection

Pruning before all Selection predicates have run can discard rows that belong in the final TopN. Enable pruning only when every Selection predicate preceding TopN runs in Stage 0 or Stage 1. Disable the extension if the planner cannot establish that ordering.

### Insufficient savings or performance regressions

With a large `topk`, wide sort columns, or many ties, the extension may save too few final reads to offset the extra Stage 1 reads and heap maintenance.

Use conservative eligibility rules and cap both `topk` and the number of sort columns. Disable pruning for the rest of the stream if the candidate ratio is too high. Static checks remain important because Stage 1 continues to read its sort columns after pruning stops. Benchmark workloads with many ties.

### Memory growth from retained blocks

Storing `{Block, row_id}` or references to column memory in the heap can prevent completed blocks from being freed. Memory usage then grows as the scan advances.

Each heap entry owns its sort key and stores only the metadata needed for eviction within the current block. It retains no `Block`, column reference, or earlier payload. Evicting an older entry releases its key without accessing the original block. Exclude variable-length sort keys or enforce a memory limit for them.

### Too many candidates in the output stream

Running Local TopN cannot retract earlier output. With some data distributions, every block can emit a new batch of candidates.

Keep the upper TopN for correctness. Monitor `final_rest_input_rows` and the `selected_rows`, `bypass_rows`, and `filtered_rows` counters under `running_topn`. A future implementation could defer materialization further by retaining candidate row IDs.

## Alternatives

### Block-local TopN

Computing TopK independently for each block requires no state across blocks. The implementation and correctness proof are simpler, and there is no need to handle eviction of candidates from earlier blocks.

This approach can emit up to `K * block_count` candidates. It cannot use a threshold established in earlier blocks to prune later blocks. Running Local TopN adds limited complexity and can prune more aggressively by carrying that threshold forward.

### Fetch payload columns by candidate row ID

The reader could first read filter and sort columns, compute the local or global TopN row IDs, and then use those IDs to fetch payload columns. This comes closest to ideal late materialization because it can limit materialization to very few rows.

DeltaMerge currently lacks an efficient way to fetch columns by candidate row ID. Adding that capability would make the design and implementation substantially more complex. This design uses Running Local TopN as the near-term solution.

## Open questions

- How should the `topk` threshold be set?
- Should the reader keep every row tied with the worst heap entry to improve result stability?
- Should variable-length sort columns remain disabled, or should each stream enforce a memory limit?
- Should the extension support ORDER BY expressions? How could it reuse existing expression actions?
- Should `EXPLAIN ANALYZE` show more detailed MSLM TopN information beyond the scan context?
- Should the cost model account for column widths and TopN selectivity?
