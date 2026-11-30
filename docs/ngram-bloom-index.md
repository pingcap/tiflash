# N-gram Bloom indexes for LIKE

On classic TiFlash replicas, a per-pack Bloom filter can skip reading Stable
text data when a required three-character substring is absent. The original
LIKE expression evaluates the remaining rows. Rare substrings in large scans
benefit most.

## Create and use an index

Configure at least one TiFlash replica on the table before adding the index.
Index creation can proceed while the replica is catching up. With a replica
count of zero, TiDB rejects new NGRAM_BLOOM indexes. When restoring a SQL dump
into an empty database, create the table, configure its replica, then add the
index. CREATE TABLE LIKE inherits the source table's replica setting.

```sql
CREATE TABLE assets (id BIGINT PRIMARY KEY, label TEXT COLLATE utf8mb4_bin);
ALTER TABLE assets SET TIFLASH REPLICA 1;
CREATE INDEX idx_label ON assets(label) USING NGRAM_BLOOM;
SHOW CREATE TABLE assets;

SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';
```

The column must be an ordinary string column. Each index covers one whole
column. A TiFlash table scan uses the filter automatically when the pushed-down
predicate qualifies. A positive LIKE on the column or LOWER(column) must have
a literal run of at least three Unicode characters. The initial implementation
supports binary, utf8_bin and utf8mb4_bin matching under the new collation
protocol. Short patterns, unsupported collations and packs without usable
summaries follow the existing scan path.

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

```sql
DROP INDEX idx_label ON assets;
```

Once TiFlash receives the drop, new scans and writers stop using that definition.
Existing summaries disappear as their files are replaced. Upgrade every TiDB
instance before creating an index of this type. Older TiDB binaries can treat
it as a TiKV index, which can produce incomplete results. Before downgrading
TiDB, drop these indexes and allow the schema change to reach all instances.
