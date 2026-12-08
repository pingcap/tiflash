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

```sql
CREATE TABLE assets (id BIGINT PRIMARY KEY, label TEXT COLLATE utf8mb4_bin);
ALTER TABLE assets SET TIFLASH REPLICA 1;
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 3;
SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, GRAM_SIZE
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM;

SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';
```

Choose 2 or 3 Unicode scalar values per gram. Use 2 to search for two-character
strings. Repeating SET with another size replaces the previous configuration.

```sql
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 2;
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id FROM assets WHERE label LIKE '%退款%';
```

TiFlash scans files with a different gram size until they are rewritten.
The information schema table reports desired configuration, including when the
replica count is zero. Save its rows with logical backups and replay SET after
restoring tables and replicas. SHOW CREATE TABLE omits this storage setting.

A positive LIKE on the column or LOWER(column) must have
a literal run at least as long as the gram size. An unescaped `%` or `_`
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
SELECT /*+ SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE label LIKE '%common%';
SET SESSION tidb_enable_tiflash_ngram_bloom = OFF;
```

This switch controls query-time pruning. TiFlash continues to build summaries
for configured columns during Stable rewrites.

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
  budget permits only zero input bytes. With 8,192 non-NULL values, the
  default 512 KiB budget fits 64 bytes per value on average. Raising the
  budget can increase compaction and snapshot ingestion CPU.
- `dt_ngram_bloom_hash_count` accepts integers from 1 to 7. It sets the number
  of bitmap positions per gram. Fewer probes may reduce CPU and delay
  saturation, but can increase false positives for short patterns. The SQL
  `GRAM_SIZE` setting independently controls the length of each gram.

The writer starts with a 16 KiB bitmap and folds it to a power-of-two size.
Nearly saturated bitmaps are discarded. An all-NULL pack can use a one-byte
empty bitmap. See the [on-disk layout](ngram-bloom-format.md) for details.

## Existing data and removal

SET and UNSET take effect asynchronously on each TiFlash replica. After schema
sync, new and rewritten Stable V3 DMFiles use the local configuration. Existing
data is updated gradually as files are rewritten. No backfill is required.

Manual COMPACT uses the configuration already applied on the replica. Running
it immediately after SET or UNSET can still use the previous configuration.
To cover existing data sooner, wait for schema sync before requesting compaction.

```sql
ALTER TABLE assets COMPACT TIFLASH REPLICA;
SHOW WARNINGS;
```

Compaction rewrites Stable files and consumes I/O. The TiFlash profile events
`DMFileNGramBloomPackProbes`, `DMFileNGramBloomPackMisses` and
`DMFileNGramBloomReadBytes` count predicate probes, excluded packs and summary bytes read. Multiple LIKE
predicates can probe the same pack more than once.
`DMFileNGramBloomRangeSkips` counts decisions to bypass a configured column
for the single-candidate guard. A file with zero candidates contributes no
range skip.

```sql
ALTER TABLE assets UNSET TIFLASH NGRAM_BLOOM ON COLUMN label;
```

Once TiFlash receives UNSET, new scans and writers stop using that definition.
Existing summaries disappear as their files are replaced.
