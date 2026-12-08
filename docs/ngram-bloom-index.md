# N-gram Bloom filters for LIKE

On classic TiFlash replicas, a per-pack Bloom filter can skip reading Stable
text data when a required substring of the configured gram size is absent. The original
LIKE expression evaluates the remaining rows. Pruning depends on how matching
rows are distributed in handle order. For example, if 64 matches are clustered
in one of 64 packs, the filter can exclude up to 63 packs. If each pack contains
one match, it must retain all 64, even at the same row selectivity.

## Configure a column

Upgrade TiFlash and all TiDB nodes before enabling this feature. Configure at
least one replica. SET can run while the replica is catching up. Each statement
sets the size for one ordinary string column. Multiple columns can be configured.

SET records the desired configuration in TiDB. Each TiFlash replica picks it
up asynchronously and builds summaries as it writes Stable files. A successful
SET does not start a backfill or guarantee coverage of existing rows.

```sql
CREATE TABLE assets (id BIGINT PRIMARY KEY, label TEXT COLLATE utf8mb4_bin);
ALTER TABLE assets SET TIFLASH REPLICA 1;
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 3;
SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, GRAM_SIZE
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'assets';
```

Load enough data to fill several packs and wait for the replica to become
available before running the TiFlash queries below. An empty table may not
have local storage yet. Replica availability alone cannot confirm that a
particular SET has reached the writer.

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';
```

Choose the gram size by the shortest **consecutive literal** you want to
search for. TiFlash counts Unicode scalar values. For example, `退款` is two
scalars and six UTF-8 bytes. All six bytes count toward the input budget.

| `GRAM_SIZE` | Grams in `退款成功` | When to use it |
| --- | --- | --- |
| 2 | `退款`, `款成`, `成功` | Two-character searches such as `%退款%` |
| 3 | `退款成`, `款成功` | Longer literals where common pairs occur in many packs |

Each column has one gram size. To make `%退款%` eligible, replace the previous
setting with 2. A pattern such as `%退_款%` still has only one-character runs.

```sql
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 2;
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id FROM assets WHERE label LIKE '%退款%';
```

A scan ignores summaries with a different gram size until the next rewrite.
The information schema table reports desired configuration, including when the
replica count is zero. Save its rows with logical backups and replay SET after
restoring tables and replicas. SHOW CREATE TABLE omits this storage setting.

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
4. The writer hashes each gram into a 16 KiB working bitmap. It discards a
   nearly saturated bitmap and folds a sparse one to save space. At file
   finalization it writes a directory and the retained bitmaps into a merged
   `<column-id>.ngb` subfile. If no pack qualifies, it omits the subfile.

For example, a pack containing `退款成功`, `退款失败` and NULL contributes
five distinct 2-grams (`退款`, `款成`, `成功`, `款失` and `失败`). The repeated
`退款` sets the same bits twice. No window joins `功` to the next row's `退`.

For `LIKE '%支付%'`, a missing bit for `支付` rules out this pack. A positive
probe only tells TiFlash to keep the pack. Different rows can supply different
grams, and distinct grams can set the same bits. The original LIKE expression
still decides which rows match, including for case-sensitive comparisons.

## When a query can skip packs

Use a positive LIKE predicate on the column or LOWER(column), on its own
or as part of an AND. Predicates under OR or NOT do not qualify. At least
one literal run must be as long as the gram size. An unescaped `%` or `_`
ends the current literal run. The initial implementation
supports binary, utf8_bin and utf8mb4_bin matching under the new collation
protocol. Short patterns, unsupported collations and packs without usable
summaries follow the existing scan path. SET warns for unsupported column
collations such as utf8mb4_general_ci and utf8mb4_unicode_ci. A CAST (including
one inserted for an explicit COLLATE) can also prevent pruning. Changing the
collation to force a probe can change the query result.

TiDB enables NGram Bloom reads by default. Use a statement hint to bypass
the summaries for one query, or set the variable for a session. A global
setting supplies the default for new sessions.

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE label LIKE '%退款%';
```

This switch controls query-time pruning. TiFlash continues to build summaries
for configured columns during Stable rewrites.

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
and checksum frames. The TiFlash profile events below count this work.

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

Each DMFile writer takes a snapshot of both values at creation. A reload
affects only subsequent writers, even during compaction. Existing files keep
their summaries until rewritten. A scan can read packs built with different
probe counts because each bitmap records its own count.

- `dt_ngram_bloom_max_pack_input_bytes` bounds the sum of uncompressed,
  non-NULL bytes in one configured column of one pack. Each value also has an
  independent 1 MiB limit. With a 2 MiB budget, two 1 MiB values fit, but one
  value of 1,048,577 bytes exceeds the per-value limit. Exceeding
  either limit leaves the whole pack uncovered for that column. A zero
  budget permits only zero input bytes. Raising the budget can increase CPU
  usage during compaction and snapshot ingestion.
- `dt_ngram_bloom_hash_count` accepts integers from 1 to 7. It sets the number
  of bitmap positions per gram. Fewer probes may reduce CPU and delay
  saturation, but can increase false positives for short patterns. The SQL
  `GRAM_SIZE` setting independently controls the length of each gram.

### Estimate construction cost

For 8,192 non-NULL values of 64 bytes each, the pack uses exactly 512 KiB
of input. At 65 bytes each it exceeds the default budget and the writer
skips hashing that column for the pack. The same applies to 22 three-byte
Chinese characters per value (66 bytes). Actual pack sizes and stored row
versions matter. A table-wide average can hide packs that exceed the limit.

| Resource | Limit | Scope |
| --- | ---: | --- |
| Uncompressed input | 512 KiB by default | One column in one pack |
| Single value | 1 MiB | One non-NULL value |
| Stored bitmap | 1 byte to 16 KiB | One covered column and pack, before framing |
| Retained bitmap capacity | 16 MiB | One column in one DMFile writer |
| Framed summary | 32 MiB | One column in one DMFile, including metadata |

The 16 MiB limit covers retained bitmap capacity only. Each configured
column has its own budget. Invalid UTF-8, near saturation or insufficient
space can also leave a pack uncovered. Other packs can still have usable
bitmaps. A covered pack with no grams (for example, all NULLs) uses a
one-byte zero bitmap and can rule out a match. An uncovered pack must
be scanned if it remains a candidate.
See [construction and lookup](ngram-bloom-format.md#construction-and-lookup)
for the hash, folding rule and file limits.

## Rewrite existing data

SET and UNSET take effect asynchronously on each TiFlash replica.
After schema sync, subsequent Stable writes use the local configuration.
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

Use a populated table with several Stable packs and a selective pattern.
For this example, keep `GRAM_SIZE 2` enabled on `assets.label`. Check the
TiDB plan with EXPLAIN to confirm a TiFlash scan. The information schema
view shows the requested setting. It cannot report coverage of a particular file.

On the serving TiFlash instance, use its native client to read these counters
immediately before and after the query. They are process-wide and cumulative.
Use a quiet instance for attribution and treat missing counters as zero.

```sql
SELECT event, value FROM system.events WHERE event LIKE 'DMFileNGramBloom%';
```

Run the query through TiDB, then repeat with the hint set to OFF. Compare
the returned IDs and the counter changes for each run separately.

```sql
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) SET_VAR(tidb_enable_tiflash_ngram_bloom=ON) */ id
FROM assets WHERE label LIKE '%退款%' ORDER BY id;
```

- An increase in `DMFileNGramBloomPackProbes` shows that TiFlash tested
  bitmaps. Multiple predicates can probe a pack more than once.
- An increase in `DMFileNGramBloomPackMisses` shows that the filter excluded
  packs. Probes without misses mean Bloom filtering excluded no packs.
- `DMFileNGramBloomReadBytes` includes metadata. Reading a header alone can
  increase it without a probe, for example after a gram size change.
- `DMFileNGramBloomRangeSkips` counts bypasses by the single-candidate
  cost check. A file with no candidates contributes no range skip.

For example, on a quiet replica with four covered packs, a query that
probes all four and excludes three adds 4 to the probe counter and 3 to
the miss counter. With the hint set to OFF, the same query returns the
same IDs and adds zero to both counters.

## Remove the configuration

```sql
ALTER TABLE assets UNSET TIFLASH NGRAM_BLOOM ON COLUMN label;
```

Once TiFlash applies UNSET, new scans ignore any remaining summaries for
that column. Writers using the updated configuration omit the column's summary.
