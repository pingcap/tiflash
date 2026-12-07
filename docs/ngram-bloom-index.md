# N-gram Bloom indexes for LIKE

On classic TiFlash replicas, a per-pack Bloom filter can skip reading Stable
text data when a required substring of the indexed gram size is absent. The original
LIKE expression evaluates the remaining rows. Pruning depends on how matching
rows are distributed in handle order. For example, if 64 matches are clustered
in one of 64 packs, the index can exclude up to 63 packs. If each pack contains
one match, it must retain all 64, even at the same row selectivity.

## Create and use an index

Configure at least one TiFlash replica before adding an index to an existing
table. Index creation can proceed while the replica is catching up. Inline
definitions in CREATE TABLE and restored table metadata can precede replica
configuration. TiFlash starts building summaries when it has a replica and
writes Stable files.

```sql
CREATE TABLE assets (id BIGINT PRIMARY KEY, label TEXT COLLATE utf8mb4_bin);
ALTER TABLE assets SET TIFLASH REPLICA 1;
CREATE INDEX idx_label ON assets(label) USING NGRAM_BLOOM;
SHOW CREATE TABLE assets;

SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';
```

The optional index setting `GRAM_SIZE` selects the number of consecutive
Unicode scalar values per gram. The default is 3. Use 2 for workloads that
search for two-character strings such as the Chinese keyword below.

```sql
CREATE INDEX idx_message ON logs(message) USING NGRAM_BLOOM GRAM_SIZE 2;
SELECT /*+ READ_FROM_STORAGE(TIFLASH[logs]) */ id FROM logs WHERE message LIKE '%退款%';
```

The accepted values are 2 and 3. At creation TiDB records the effective
size in the index metadata. Omitting the option stores 3.
`SHOW CREATE TABLE` prints the stored size in both cases.
Indexes on the same physical column share a summary and must agree on the
gram size. To change a column's size, drop the old index definitions on that
column and create the replacement. TiFlash checks each Stable file's stored
gram size against the current definition. A mismatch falls back to scanning
that file until it is rewritten.

The column must be an ordinary string column. Each index covers one whole
column. A positive LIKE on the column or LOWER(column) must have
a literal run at least as long as the gram size. An unescaped `%` or `_`
ends the current literal run. The initial implementation
supports binary, utf8_bin and utf8mb4_bin matching under the new collation
protocol. Short patterns, unsupported collations and packs without usable
summaries follow the existing scan path.

TiDB enables NGram Bloom reads by default. Use a statement hint to bypass
the summaries for one query, or set the variable for a session. A global
setting supplies the default for new sessions.

```sql
SELECT /*+ SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE label LIKE '%common%';
SET SESSION tidb_enable_tiflash_ngram_bloom = OFF;
```

This switch controls query-time pruning. TiFlash continues to build summaries
for indexed columns during Stable rewrites.

TiFlash applies primary-key ranges, requested pack sets and ordinary min/max
predicates first. With one candidate left in a multi-pack file, plain LIKE
bypasses the index when its checksummed header and directory alone would cost
at least as many bytes as an average compressed pack of the indexed column.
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

These TiFlash profile settings control construction for all indexed columns
on the replica. The example shows the defaults.

```toml
[profiles.default]
dt_ngram_bloom_max_pack_input_bytes = 524288
dt_ngram_bloom_hash_count = 7
```

Each DMFile writer copies both values at creation. Existing files keep their
summaries until rewritten. A scan can read packs built with different probe
counts because each bitmap records its own count.

- `dt_ngram_bloom_max_pack_input_bytes` bounds the sum of uncompressed,
  non-NULL bytes in one indexed column of one pack. Each value also has an
  independent 1 MiB limit. With a 2 MiB budget, two 1 MiB values fit, but one
  value of 1,048,577 bytes exceeds the per-value limit. Exceeding
  either limit leaves the whole pack uncovered for that column. A zero
  budget permits only zero input bytes. Raising the budget can increase
  compaction and snapshot ingestion CPU.
- `dt_ngram_bloom_hash_count` accepts integers from 1 to 7. It sets the number
  of bitmap positions per gram. Fewer probes may reduce CPU and delay
  saturation, but can increase false positives for short patterns. The SQL
  `GRAM_SIZE` setting independently controls the length of each gram.

The writer starts with a 16 KiB bitmap and folds it to a power-of-two size.
Nearly saturated bitmaps are discarded. An all-NULL pack can use a one-byte
empty bitmap. See the [on-disk layout](ngram-bloom-format.md) for details.

## Existing data and removal

DDL publishes the index definition. TiFlash generates summaries for new and
rewritten V3 DMFiles once it has synchronized the schema. To cover existing
data sooner, compact the replica after synchronization and check for warnings.

```sql
ALTER TABLE assets COMPACT TIFLASH REPLICA;
SHOW WARNINGS;
```

Compaction rewrites Stable files and consumes I/O. The TiFlash profile events
`DMFileNGramBloomPackProbes`, `DMFileNGramBloomPackMisses` and
`DMFileNGramBloomReadBytes` count pack probes, exclusions and summary bytes read.
`DMFileNGramBloomRangeSkips` counts decisions to bypass an indexed column
for the single-candidate guard. A file with zero candidates contributes no
range skip.

```sql
DROP INDEX idx_label ON assets;
```

Once TiFlash receives the drop, new scans and writers stop using that definition.
Existing summaries disappear as their files are replaced.
