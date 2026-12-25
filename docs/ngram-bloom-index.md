# N-gram Bloom filters for LIKE

On classic TiFlash replicas, a per-pack Bloom filter can skip reading Stable
text data when a required substring of the configured gram size is absent. The original
LIKE expression evaluates the remaining rows. Pruning depends on how matching
rows are distributed in handle order. For example, if 64 matches are clustered
in one of 64 packs, the filter can exclude up to 63 packs. If each pack contains
one match, it must retain all 64, even at the same row selectivity.

## Protocol

TiFlash reads schema action `97` (`ModifyTiFlashNgramBloom`) for SET, UNSET
and gram size changes. DAG flag bit 13 (`8192`) disables N-gram Bloom pruning
for a request. Bit 12 is independent and has no effect on pruning. The original
LIKE expression still determines the result.

## Quick start

Upgrade TiFlash and all TiDB nodes before using this feature. The
[companion TiDB change](https://github.com/pingcap/tidb/pull/75130) must use
the same schema action and DAG flag.
Use a quiet Classic test cluster with one TiFlash instance and the new
collation protocol. Open a UTF-8 TiDB session and a native TiFlash client
(`tiflash client` on the replica with its configured host and TCP port).
Run all blocks in the same TiDB session unless marked **TiFlash**.

### 1. Configure a column and load data

Use a fresh database. Stop if `ngram_demo` already exists. The three
32-row inputs generate 32,768 consecutive primary keys. Only IDs 14 and 15
contain `退款`, so the matches are close together in handle order.

```sql
CREATE DATABASE ngram_demo;
USE ngram_demo;
CREATE TABLE assets (
    id BIGINT PRIMARY KEY CLUSTERED,
    label TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
);
ALTER TABLE assets SET TIFLASH REPLICA 1;
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 2;
SELECT COLUMN_NAME, GRAM_SIZE FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'assets';

INSERT INTO assets
WITH RECURSIVE seq(n) AS (
    SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 31
)
SELECT i, CASE i WHEN 14 THEN '退款成功' WHEN 15 THEN '退款失败' ELSE '订单完成' END
FROM (SELECT 1 + a.n + 32 * b.n + 1024 * c.n AS i
      FROM seq a CROSS JOIN seq b CROSS JOIN seq c) AS ids;
```

### 2. Check the replica and write Stable data

The configuration view should show `label` and `2`. Repeat the following
query until `AVAILABLE` is 1. This means the replica can serve reads.

```sql
SELECT AVAILABLE FROM INFORMATION_SCHEMA.TIFLASH_REPLICA
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'assets';
```

**TiFlash** — Check that this replica has persisted the setting before
requesting a rewrite. Repeat until the query returns 1. This diagnostic
depends on the local metadata format in this build and assumes only one
configured column. It does not measure file coverage.

```sql
SELECT create_table_query LIKE '%"tiflash_ngram_bloom"%"gram_size":2%' AS synced
FROM system.tables
WHERE tidb_database = 'ngram_demo' AND tidb_name = 'assets' AND is_tombstone = 0;
```

In TiDB, confirm that the replica sees 32,768 rows. Request a rewrite for
this small test table and check for warnings.

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ COUNT(*) FROM assets;
ALTER TABLE assets COMPACT TIFLASH REPLICA;
SHOW WARNINGS;
EXPLAIN SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE label LIKE '%退款%' ORDER BY id;
```

### 3. Compare the same query with pruning on and off

Look for `mpp[tiflash]` or `cop[tiflash]` in the plan. Take a counter
reading before the first query, between the two queries and after the last
one. Subtract consecutive readings. Missing counters start at zero.

**TiFlash** — Take each reading with this query.

```sql
SELECT event, value FROM system.events WHERE event LIKE 'DMFileNGramBloom%';
```

In TiDB, run the two statements separately.

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) SET_VAR(tidb_enable_tiflash_ngram_bloom=ON) */ id
FROM assets WHERE label LIKE '%退款%' ORDER BY id;
```

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE label LIKE '%退款%' ORDER BY id;
```

Both queries should return IDs 14 and 15. One local run produced the
following deltas. Pack counts vary with the physical layout.

| Pruning | IDs | Δ DMFileNGramBloomPackProbes | Δ DMFileNGramBloomPackMisses |
| --- | --- | ---: | ---: |
| ON | 14, 15 | 4 | 3 |
| OFF | 14, 15 | 0 | 0 |

The ON query tested four packs and skipped three. See
[Verify pruning](#verify-pruning) for the counter definitions and
[Troubleshooting](#troubleshooting) if the counters stay at zero.

If you want to try the later examples, keep the table until you finish.
Otherwise, drop the test database you created in step 1.

```sql
DROP DATABASE ngram_demo;
```

## Configure a column

Use a public, non-generated string or binary column long enough for the
gram size. Each column has one setting. To change it, issue SET again.

Choose the gram size by the shortest **consecutive literal** you want to
search for. TiFlash counts Unicode scalar values. For example, `退款` is two
scalars and six UTF-8 bytes. All six bytes count toward the input budget.

| `GRAM_SIZE` | Grams in `退款成功` | When to use it |
| --- | --- | --- |
| 2 | `退款`, `款成`, `成功` | Two-character searches such as `%退款%` |
| 3 | `退款成`, `款成功` | Longer literals where common pairs occur in many packs |

To switch the quick start table to 3-grams, run the following statement.

```sql
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 3;
```

After the replica applies the change, `%退款%` is too short to probe.
Set the size back to 2 to use the quick start query again. A pattern
such as `%退_款%` has only one-character runs at either size.

## Configuration lifecycle

SET records one gram size per column ID in TiDB. Configure a positive
replica count first. You can run SET while the replica is catching up and
configure multiple columns with separate statements. Schema sync and
Stable file creation happen separately on each replica.

```mermaid
flowchart TD
    A[SET or UNSET in TiDB] --> B[Desired settings in TableInfo]
    B -->|Async schema sync| C[Local settings per replica]
    C --> D[New Stable writer]
    E[Existing Stable files] -->|Only on rewrite| D
    D -->|Configured and eligible| F[Pack with a summary]
    D -->|Unset or ineligible| G[Pack without a summary]
```

The table below describes new reads and writers **after local sync**.
An operation already in progress can keep its earlier settings. SET and
UNSET schedule no backfill. Repeating either statement with the same
effect publishes a fresh TiDB schema version without forcing a rebuild.

| Operation | Existing Stable files | New Stable files |
| --- | --- | --- |
| SET size 3 | Only matching 3-gram summaries can be used | Build 3-grams for eligible packs |
| Repeat SET size 3 | No change | Continue building 3-grams |
| Change 3 to 2 | Ignore 3-gram summaries | Build 2-grams for eligible packs |
| UNSET or repeat UNSET | Ignore any remaining summaries | Omit summaries for this column |
| Disable pruning for a query | Bypass summaries for that query | Writer settings stay unchanged |

The information schema view reports desired settings even when the replica
count drops to zero. SHOW CREATE TABLE omits them. For a logical backup,
save the view's rows and replay SET after restoring tables and replicas.

## How TiFlash builds a summary

1. Schema sync persists the column IDs and gram sizes locally and publishes
   them to the DeltaMerge store. An operation already in progress can keep
   an earlier configuration.
2. When a merge or snapshot ingestion writes a classic Stable V3 DMFile,
   the writer builds a separate filter for each configured string column in
   each physical pack. The file must have checksums enabled and a nonzero
   frame length. This pruning applies only to Stable reads.
3. The writer checks the input sizes, skips NULLs and decodes each value as
   UTF-8. It lowercases each scalar and slides the window one scalar at a time.
   The window starts over at each row. All rows in that column and pack
   contribute to the same bitmap.
4. The writer hashes each gram into a 16 KiB working bitmap. After hashing,
   it tries folding the bitmap in half. At file finalization it writes the
   directory and retained bitmaps to `<column-id>.ngb` if any pack qualifies.

| Trigger | Writer action | Keep the summary for this column and pack? |
| --- | --- | --- |
| The next fold would exceed the density threshold | Stop folding. Keep the last accepted bitmap, or the full 16 KiB if the first fold would exceed the threshold. | Yes |
| The working bitmap reaches the saturation threshold during hashing | Stop hashing immediately and discard the partial bitmap. | No |
| Pack input exceeds its budget, a value exceeds 1 MiB, UTF-8 is invalid, or the file budget cannot fit the summary | Leave this column uncovered in this pack. | No |

Early stop is one reason a pack can lack a summary. A surviving candidate
with no summary for this column takes the normal scan path. A covered all-NULL
pack can store a one-byte zero bitmap.

### From rows to candidate packs

Consider three small packs with `GRAM_SIZE 2`. The table shows distinct
grams for illustration. The file stores their hashed bits. Repeated grams
set the same bits, NULL contributes nothing, and no window crosses a row
boundary.

| Pack | Values of `label` | Distinct grams |
| --- | --- | --- |
| 1 | `退款成功`, `退款失败`, NULL | `退款`, `款成`, `成功`, `款失`, `失败` |
| 2 | `支付成功`, `支付失败` | `支付`, `付成`, `成功`, `付失`, `失败` |
| 3 | `退款申请`, `申请成功` | `退款`, `款申`, `申请`, `请成`, `成功` |

For `label LIKE '%退款成功%'`, the literal run yields three overlapping
grams. A single missing bit for **any** required gram rules out the pack.
Assuming all three packs have usable summaries and no hash collisions,
the decisions are as follows.

| Pack | `退款` | `款成` | `成功` | Decision |
| --- | --- | --- | --- | --- |
| 1 | Present | Present | Present | Read the pack and evaluate LIKE |
| 2 | Absent | Absent | Present | Skip |
| 3 | Present | Absent | Present | Skip |

Only `退款成功` in pack 1 matches. A positive probe cannot establish a match,
even without a hash collision. For example, a pack containing only
`退款成` and `款成功` supplies all three grams across two rows. TiFlash
keeps the pack, then LIKE rejects both rows. Hash collisions can also
retain a pack. The original predicate preserves case-sensitive semantics
even though the bitmap uses lowercase grams.

## When a query can skip packs

Use a positive LIKE predicate on a direct column or LOWER(column). The
following examples assume `GRAM_SIZE 2` and pushdown to TiFlash.
The pattern must be constant and the escape character must be ASCII.
Under the new collation protocol, the LIKE expression must use
`binary`, `utf8_bin` or `utf8mb4_bin`. Eligibility allows a probe.
The pack must still have a usable summary and pass the cost check.

Classic bitmap and fast scans apply the filter to Stable data after building
the visibility bitmap. Both stages of late materialization use the same pack
decisions. Delta rows, ordered merge reads, ANN and full-text searches, and
disaggregated storage bypass this optimization.

| Predicate | Eligible? | Reason |
| --- | --- | --- |
| `label LIKE '%退款%'` | Yes | One complete gram |
| `label LIKE '%退款成功%'` | Yes | Three overlapping grams |
| `label LIKE '%退%'` | No | The literal is too short |
| `label LIKE '%退_款%'` | No | The wildcard splits the two characters |
| `label LIKE '%退款%成功%'` | Yes | Two independent runs supply one gram each |
| `LOWER(label) LIKE '%abc%'` | Yes | LOWER on a direct column is supported |
| `label LIKE '%退款%' AND label LIKE '%成功%'` | Yes | Each eligible conjunct can prune |
| `label LIKE '%退款%' OR label LIKE '%成功%'` | No | Predicates under OR are skipped |
| `label NOT LIKE '%退款%'` | No | Absence cannot rule out a match for NOT LIKE |
| `label LIKE '%abc%'` with `utf8mb4_general_ci` | No | Unsupported comparison collation |

An unescaped `%` or `_` ends a literal run. Escaped wildcards count as
literal characters. SET warns for unsupported column collations such as
utf8mb4_general_ci and utf8mb4_unicode_ci. A CAST (including one inserted
for an explicit COLLATE) can also prevent pruning. Changing the collation
to force a probe can change the query result.

TiDB enables `tidb_enable_tiflash_ngram_bloom` by default. Use the
[quick start](#quick-start) hint to bypass summaries for one query or set
the variable for a session. A global setting supplies the default for new
sessions. The switch controls query-time pruning. TiFlash continues to build
summaries for configured columns during Stable rewrites.

### When probing costs more than scanning

TiFlash applies primary-key ranges, requested pack sets and ordinary min/max
predicates first. With one candidate left in a multi-pack file, plain LIKE
bypasses the filter when its checksummed header and directory alone would cost
at least as many bytes as an average compressed pack of the configured column.
This comparison uses the column data stream size recorded in that DMFile.
A group containing LOWER on a nonbinary string can still probe to save the
row-level lowercase conversion. LOWER on a binary string returns the original
bytes and uses the same cost check as plain LIKE.
A miss can reduce the candidate set for the next column. When all candidates
pass, a query pays for the header, directory and framed bitmap of each covered
candidate pack it probes, then scans the candidate data. For example, probing
16 packs with 16 KiB bitmaps reads 256 KiB of bitmap payload plus metadata
and checksum frames.

### Memory and I/O during a scan

The reader [streams the bitmaps](ngram-bloom-format.md#bounds-and-failure-handling)
through one decoded buffer per active file-column read. It tests the LIKE
conjuncts for a pack in order and stops at the first miss. If any selected
bitmap fails validation, the scan keeps the candidates it had before reading
that column. Only the bytes read count toward the Bloom events for that
failed read.

A local DMFile comparison used 1,024 packs with 16 KiB bitmaps and two
LIKE predicates on the same column. The sparse selection covered pack IDs
0–16, 31–49 and 1023. Both readers returned the same pack IDs and issued
the same reads in each case.

| Candidates | Peak decoded bytes before | Peak decoded bytes streaming | Summary bytes read | `pread` calls |
| --- | ---: | ---: | ---: | ---: |
| All 1,024 | 16,777,216 | 16,384 | 16,806,987 | 71 |
| Sparse 37 | 606,208 | 16,384 | 620,187 | 7 |

Peak decoded bytes measure the combined capacity of live bitmap vectors.
Coalesced reads, checksum buffers and pack metadata use additional memory.

## Rewrite existing data

Old files gain or lose summaries only as they are rewritten.

Manual COMPACT uses the configuration already applied on the replica. Running
it immediately after SET or UNSET can still use the previous configuration.
To cover existing data sooner, wait for schema sync before requesting compaction.

```sql
ALTER TABLE assets COMPACT TIFLASH REPLICA;
SHOW WARNINGS;
```

Compaction consumes I/O. Successful completion does not guarantee that every
pack has a summary.

## Verify pruning

Follow the [quick start](#quick-start) to compare ordered IDs and counter
deltas for the same query. EXPLAIN identifies the engine. Only runtime
measurements tell you whether the filter excluded any packs. The native
`system.events` counters are cumulative across the TiFlash process.
With multiple replicas, check every instance serving the query and avoid
concurrent workloads when attributing deltas.

- `DMFileNGramBloomPackProbes` counts bitmap tests. Multiple predicates can
  probe the same pack. For example, 24 probes and 12 misses across 12
  candidate packs can mean all 12 were skipped. Dividing misses by probes
  would give a misleading 50% skip rate.
- `DMFileNGramBloomPackMisses` counts packs excluded by a negative probe.
- `DMFileNGramBloomReadBytes` includes metadata as well as bitmap reads.
- `DMFileNGramBloomRangeSkips` counts bypasses by the single-candidate
  cost check. A file with no candidates contributes no range skip.

## Troubleshooting

Start with the TiDB plan, then compare counter deltas on the serving
replica. The short counter names below omit the `DMFileNGramBloom` prefix.

| Observation | What to check |
| --- | --- |
| SET succeeded and the replica is available, but probes stay at zero | Confirm a TiFlash scan, the query switch and [predicate eligibility](#when-a-query-can-skip-packs). Check local schema sync and whether the data has reached Stable files. |
| ReadBytes rises but PackProbes stays at zero | Reading a header alone costs bytes. After changing gram size, old summaries can still carry the previous size. |
| RangeSkips rises | A file had one candidate left and the [cost check](#when-probing-costs-more-than-scanning) bypassed the filter. |
| PackProbes rises but PackMisses stays at zero | Every tested pack may contain the required grams. Check how matches are distributed in handle order and consider false positives. |
| Only some packs have summaries | Check for older files, invalid UTF-8, saturation and [per-pack and file limits](#estimate-construction-cost). Uncovered packs remain eligible for a normal scan. |
| The query is slower with pruning on | Compare ReadBytes and PackMisses. Reading bitmaps can outweigh the savings when few packs are excluded. Compare with the OFF hint on the same data. |

## Which settings to tune

| Setting | Who sets it | When it takes effect | What it controls |
| --- | --- | --- | --- |
| `GRAM_SIZE` (2 or 3) | A user with ALTER privilege on the table, by TiDB column DDL | After each replica syncs, new scans use matching summaries and new writers use the selected size. Existing files gain the new size on rewrite. | The shortest consecutive literal that can prune on that column. |
| `dt_ngram_bloom_max_pack_input_bytes` (default 524288 B) | TiFlash operator, in the instance profile | Each new DMFile writer snapshots it at creation, including after a profile reload. | Trades ingestion and compaction CPU for coverage of larger inputs per column and pack. |
| `dt_ngram_bloom_hash_count` (`k` = 1–7, default 7) | TiFlash operator, in the instance profile | Same writer snapshot. Each bitmap retains its own `k` until rewrite. | Trades the cost of hashing each gram against bitmap size and false positives. |
| `tidb_enable_tiflash_ngram_bloom` (default ON) | SQL user, by TiDB statement hint or session variable. An administrator can set the global default for new sessions. | When TiDB plans the query. | Enables or bypasses summary reads, including for ON/OFF comparisons on the same data. |

**Fixed heuristics.** For a candidate fold with set-bit fraction `d`, the
writer requires both `d^k ≤ 0.01` and `d ≤ 0.50`. The 1% target estimates
the chance that one absent gram passes and applies only to candidate folds.
The 50% cap limits further space savings once a fold would set more than
half the bits. During hashing, early stop saves CPU once the working bitmap reaches
`d^(16*k) ≥ 0.5`. At that density, even 16 distinct absent grams would all
pass at least half the time under the independent-bit model.
The [format description](ngram-bloom-format.md#construction-and-lookup)
gives the folding calculation for each `k`.

## Configure Stable writers

These TiFlash profile settings control construction for all configured columns
on the replica. The example shows the defaults.

```toml
[profiles.default]
dt_ngram_bloom_max_pack_input_bytes = 524288
dt_ngram_bloom_hash_count = 7
```

Use nonnegative TOML integers or quoted decimal digits. Fractions, signs
inside strings, whitespace, unit suffixes such as `2MiB`, and values above
`18446744073709551615` are invalid. An invalid writer setting prevents
startup. During a reload TiFlash logs the error and keeps both previous
values. As with other `dt_*` settings, removing a key on reload preserves
the last value for background writers. A new session can then show the
default in `system.settings`. To reset the writer value, set the default
explicitly or omit the key and restart the server.

Reloading the TiFlash profile updates the pair of settings used by subsequent
DMFile writers. A writer that has already started finishes with its original
snapshot, even during compaction. TiDB SQL exposes no session or per-query
override for the writer's hash count. Operators can reload it independently
of TiDB schema sync. New or rewritten files use the new writer settings.
Existing bitmaps keep their recorded count and remain readable alongside
new ones until their files are rewritten.

- `dt_ngram_bloom_max_pack_input_bytes` bounds the sum of uncompressed,
  non-NULL bytes in one configured column of one pack. Each value also has an
  independent 1 MiB limit. With a 2 MiB budget, two 1 MiB values fit, but one
  value of 1,048,577 bytes exceeds the per-value limit. Exceeding
  either limit leaves the whole pack uncovered for that column. A zero
  budget permits only zero input bytes. Raising the budget can increase CPU
  usage during compaction and snapshot ingestion.
- A smaller `k` uses fewer probes per gram but tightens the folding limit.
  This can leave larger bitmaps to read. Compare build CPU, summary bytes read
  and packs excluded on rewritten data when choosing `k`.

### Estimate construction cost

The target number of rows per stable pack defaults to 8,192 and can be configured with `dt_segment_stable_pack_rows`.
For 8,192 non-NULL values of 64 bytes each, the pack uses exactly 512 KiB
of input. At 65 bytes each it exceeds the default budget and the writer
skips hashing that column for the pack. The same applies to 22 three-byte
Chinese characters per value (66 bytes). Actual pack sizes and stored row
versions matter. A table-wide average can hide packs that exceed the limit.

| Resource | Limit | Scope and trade-off |
| --- | ---: | --- |
| Uncompressed input | 512 KiB by default | Configurable budget for one column in one pack. |
| Single value | 1 MiB | Fixed cap on input from any one non-NULL value. |
| Working bitmap | 16 KiB | Fixed construction space per column and pack. A larger bitmap could exclude more packs but would cost more to read if retained at full size. Folding can reduce the stored bitmap to one byte. |
| Retained bitmap capacity | 16 MiB | Fixed memory budget per column in one DMFile writer until finalization. Larger early bitmaps leave less room for later packs. |
| [Framed summary](ngram-bloom-format.md#bounds-and-failure-handling) | 32 MiB | Fixed on-disk limit per column in one DMFile, including the directory and checksum frames. A pack that would exceed the limit stays uncovered. |

A [DMFile experiment](benchmarks/fold-vs-fixed.csv) compared fixed 16 KiB
bitmaps with the current folding policy on the same 10 synthetic packs.
The table shows fixed → folded for each metric. Skips are cumulative over
144 short patterns and 144 long patterns, with 1,440 pack decisions per group.

| `k` | Summary bytes per query | Short-pattern packs skipped | Long-pattern packs skipped |
| ---: | ---: | ---: | ---: |
| 7 | 115,005 → 60,285 B (−47.6%) | 909 → 909 | 1,008 → 1,008 |
| 3 | 131,405 → 76,685 B (−41.6%) | 969 → 968 | 1,103 → 1,103 |

## Remove the configuration

```sql
ALTER TABLE assets UNSET TIFLASH NGRAM_BLOOM ON COLUMN label;
```

Once TiFlash applies UNSET, new scans ignore any remaining summaries for
that column. Writers using the updated configuration omit the column's summary.
