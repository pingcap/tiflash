# NGram Bloom summary layout

For SQL examples and writer settings, see the [usage guide](ngram-bloom-index.md).

A classic Stable V3 DMFile can store one `<column-id>.ngb` merged subfile per
configured text column. The containing DMFile supplies its physical range,
checksum algorithm and frame length. Writers require a persisted checksum
algorithm and a nonzero frame length. The summary consists of a fixed header,
a directory and raw bitmaps. The header, the directory and each covered pack
bitmap start separate DMFile checksum streams. All integer fields below use
unsigned little-endian encoding without padding.

## Header

Offsets refer to the 35 plaintext bytes inside the header stream.

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | ASCII `NGBLOOM` followed by a zero byte |
| 8 | 1 | Layout identifier, 1 |
| 9 | 1 | Flags, 0 |
| 10 | 8 | Physical DMFile ID shared by references to this immutable file |
| 18 | 4 | Keyspace ID |
| 22 | 8 | Column ID as a 64-bit bit pattern |
| 30 | 2 | Number of packs P, 1 through 65,535 |
| 32 | 1 | Gram size in Unicode scalar values, 2 or 3 |
| 33 | 1 | Hash algorithm ID, 1 for the gram hash and double hashing below |
| 34 | 1 | Normalization ID, 1 for the TiFlash Unicode lowercase mapping |

The reader accepts this single layout. All flag bits are mandatory to
understand. Layout 1 defines no flags, so any set bit makes the reader fall
back to ordinary scanning for the column. An unknown layout, gram size,
hash algorithm or normalization ID also triggers this fallback. The reader also
requires the file gram size to match the current column configuration before
loading its directory or bitmaps.

Normalization ID 1 identifies the Unicode scalar-to-lowercase mapping used
to build the bitmaps and compile patterns. A change to that mapping requires
a new normalization ID, so readers cannot prune with incompatible bitmaps.

## Directory

The directory contains exactly `13*P + 8` plaintext bytes. Each pack has one
descriptor in the same physical order as the DMFile pack statistics.

| Order | Count | Layout | Meaning |
| --- | ---: | --- | --- |
| Pack descriptors | P | rows u32, parameters u8, digest u64 | Rows must match DMFile pack statistics. Zero parameters and a zero digest mark an uncovered pack. |
| Trailer | 1 | digest u64 | SipHash-2-4 with zero keys over the entire plaintext header and all pack descriptors, excluding the trailer. |

For a covered pack's parameter byte p, bits 0–2 store the actual number of
hash probes k, from 1 through 7. Bits 3–7 store e, the base-2 logarithm of
the bitmap size in bytes. The reader accepts e from 0 through 14. The payload
contains exactly `B = 2^e` raw bytes. For example, p = 0x6f means k = 7 and
B = 8192 bytes. The descriptor's digest is SipHash-2-4 with zero keys over p
followed by these B plaintext bytes.

Each covered pack has its own bitmap, even when another pack has identical
contents. The first bitmap starts immediately after the framed directory.
Each next offset is the previous offset plus the previous bitmap's framed
size. An uncovered pack has no payload or frame. For a plaintext length L
the framed size is `L + ceil(L / frame_length) * frame_header_bytes`. The
final bitmap must end at the subfile boundary. With the classic cluster's
XXH3 setting a frame header occupies 16 bytes.

## Construction and lookup

The writer starts a fresh window for each non-NULL value and treats every
character in the stored value literally. The query compiler uses the same
window for each literal run of the LIKE pattern. Unescaped `%` and `_`
reset the query window. Escaped wildcards contribute literal characters.

Both paths apply the same lowercase mapping to each Unicode scalar and pack
the most recent `gram_size` consecutive scalars into an unsigned integer,
using 21 bits per scalar and placing the oldest scalar first (most significant).
Both supported sizes fit in one UInt64 (42 bits for size 2 and 63 bits for
size 3). Each path applies CityHash v1.0.2 `Hash128to64` to the pair
`(gram, 0x9e3779b97f4a7c15)`. For hash h, probe i tests bit
`(low32(h) + i * (high32(h) | 1)) & (8*B - 1)`, with i from 0 through
k−1. Bit 0 is the low bit of byte 0. The original LIKE expression evaluates
the remaining rows.

The writer selects k from 1 through 7 (default 7) and starts with a
16,384-byte working bitmap. After completing a pack it tries halving the
bitmap by OR-ing the upper half onto the lower half. It measures the fraction
`d` of set bits in the **candidate** bitmap. Under the independent-bit model,
a single absent gram passes with probability approximately `d^k`. The writer
accepts the fold when `d <= min(0.50, 0.01^(1/k))` and tries the next halving.
At k = 3 the limit is about 21.54%. At k = 7 the model gives 51.79%,
so the 50% cap applies.

A rejected fold leaves the last accepted bitmap in place, or the full
working bitmap if the first fold would exceed the limit. The 1% target
only governs folding. Even a denser full bitmap can help rule out a query
with several absent grams. The reader uses the stored size B and k. OR
preserves the bits for every inserted gram.

The builder skips NULL rows. A covered pack containing no grams, including an
all-NULL pack, stores a one-byte zero bitmap with the selected k. Before
hashing, the writer checks the per-column pack input budget (default 512 KiB)
and the independent 1 MiB limit on each value. Neither limit is used by the
reader. Exceeding either limit, invalid UTF-8, or near saturation leaves the
pack uncovered with zero parameters and digest. A column with no covered
packs has no summary.

For a working bitmap with a fraction `d` of bits set, the independent-bit
model predicts that 16 distinct missing grams all pass with probability
`d^(16*k)`. Construction stops as soon as this estimate reaches 50%. This
leaves 808 zero bits for k = 7 and 1,879 for k = 3. The actual skip rate
depends on the workload.

## Bounds and failure handling

Each file-column directory is limited to 1 MiB. At the wire limit of 65,535
packs it occupies 851,963 plaintext bytes. A larger pack count cannot be
represented, so the writer omits that file-column summary. The same pack
count also bounds in-memory descriptors.

The writer charges the allocated capacity of each retained bitmap against a
16 MiB payload budget. The physical subfile is limited to 32 MiB including
all frames. Before retaining a bitmap the writer accounts for physical header
and directory bytes, reserving space for all representable pack descriptors.
The writer allocates this budget in physical pack order. A pack exceeding
either budget stays uncovered. Earlier packs keep their bitmaps, so coverage
can favor the start of the file. A later, smaller bitmap can still fit the
remaining budget. Once no payload bytes remain, construction stops for all
subsequent packs in the column.

The reader verifies the file identity, parameters, pack rows and entire
directory. It derives every physical range and checks the 16 MiB cumulative
bitmap limit before reading payloads. It selects covered packs that survive
the preceding filters and coalesces physically adjacent ranges up to 256 KiB
per request. A single larger framed bitmap is read on its own. The reader
never bridges a gap containing an unselected bitmap.

For each column the reader reserves one decoded bitmap buffer sized to the
largest selected pack (at most 16 KiB). The directory, selected ranges,
framed I/O and checksum buffers, and pending pack IDs are separate. The
reader checks each pack's frames, digest and bitmap before probing the
column's LIKE predicates in order. The first miss rules out the pack. The
next pack reuses the same buffer even when its folding size differs.

Only after the last selected bitmap passes validation does the reader apply
the pending misses and report coverage, probes and misses. A read or
validation failure discards this column's decisions and counts. Bytes
already read still count. Earlier columns' decisions remain in effect.
Pruning affects only Stable payload reads after MVCC visibility is known.
Late materialization uses the same pack decisions for both streams.
