# Numeric CASTs for refresh writes

[TiFlash #11463](https://github.com/pingcap/tiflash/pull/11463) provides the request policy
for pushed expressions. This part of the [refresh plan](https://github.com/windtalker/tidb/blob/docs/tiflash-strict-mode/docs/design/2026-12-16-tiflash-strict-mode/implementation.md)
covers integer, real and decimal conversions and the shared execution path for `tidb_cast`.
The reference is TiDB's [vectorized CAST implementation](https://github.com/pingcap/tidb/blob/771b32305b29ccc04b47c0bc85395a396c3d604f/pkg/expression/builtin_cast_vec.go)
and its scalar equivalents.

## Request policy and execution

For recoverable truncation errors, an INSERT with strict truncation handling
raises an error. `TRUNCATE_AS_WARNING` retains the converted value and records
a warning. `IGNORE_TRUNCATE` takes precedence and suppresses the warning.
For example, converting `'2x'` to DOUBLE before a partial `SUM(txt)` can fail
on a strict write or contribute 2 on a loose write.

TiDB sends `InUnionMetadata` for casts inside a UNION. Casting `'-1'` to an
unsigned integer yields zero with `in_union` and the maximum unsigned integer
without it. The analyzer distinguishes these expressions even when the input
and output types match.

An MPP UNION can add a CAST just to make a column nullable. TiFlash preserves
unsigned integer values across changes in nullability or display width.
For example, combining `BIGINT(19) UNSIGNED` and `BIGINT(20) UNSIGNED` preserves
`18446744073709551615` in TiFlash and MySQL 8.0.46. TiDB at `edfca069d099`
returns zero for that value when the width change triggers `CastIntAsInt`.

When the target is nullable, the conversion skips NULL rows because their
nested values can contain invalid text or overflowing numbers. A NULL input
to a non-nullable target raises an error. Short-circuited AND and OR expressions
must also skip conversions on unselected rows. The planner conservatively treats
ordinary CASTs as potentially throwing under the strict truncation policy.
This can add filtering work for partially selected blocks.

## String to DOUBLE

TiFlash follows TiDB's [`getValidFloatPrefix`](https://github.com/pingcap/tidb/blob/edfca069d099534fdbc03c8dd6215d2a41fd5d28/pkg/types/convert.go#L702-L758).
When the scanner reaches NUL, it keeps the last complete numeric prefix.
For example, `BINARY(4)` pads `'2e+'` to `0x32652B00`, which casts to `2` without
a warning. An unpadded `'2e+'` or an invalid character before NUL triggers
truncation and fails a strict INSERT.

## Decimal exponents

When casting strings to DECIMAL, TiFlash follows TiDB's
[`strToInt`](https://github.com/pingcap/tidb/blob/edfca069d099534fdbc03c8dd6215d2a41fd5d28/pkg/types/helper.go#L132-L189)
for the exponent. For example, `'1e 2'` casts to `100.0` as `DECIMAL(4,1)`
and to `1` as DOUBLE in a SELECT. When an exponent shift exceeds TiDB's
internal precision, TiFlash accounts for the carry from the first rounding
step before rounding to the target scale.

### Known difference when the carry reaches the leading digit

If a carry requires another word in a full decimal buffer, TiDB's
[`Shift`](https://github.com/pingcap/tidb/blob/edfca069d099534fdbc03c8dd6215d2a41fd5d28/pkg/types/mydecimal.go#L589-L596)
can return early when [`Round` reports truncation](https://github.com/pingcap/tidb/blob/edfca069d099534fdbc03c8dd6215d2a41fd5d28/pkg/types/mydecimal.go#L932-L961).
TiFlash keeps the exponent in this case.

```sql
SELECT CAST(CONCAT('.', REPEAT('9', 73), '5e1') AS DECIMAL(4,1));
```

The exact value is just below 10. TiFlash rounds it to `10.0`. TiDB at
`edfca069d099` returns `1.0` before applying the exponent. Both engines reject
this input on a strict INSERT. The difference can affect SELECT, non-strict
INSERT and INSERT IGNORE.

### Known difference in decimal scale

For the loose write below, both engines retain the low 81 digits and obtain
the numeric value 4. TiDB's overflowing `MyDecimal` loses its fractional digits,
so the outer CAST produces `4`. TiFlash keeps one scale for the entire decimal
column and produces `4.0`. The extra characters can affect a later width check.

```sql
CREATE TEMPORARY TABLE cast_source (s VARCHAR(100));
CREATE TEMPORARY TABLE cast_result (d VARCHAR(32));
INSERT INTO cast_source VALUES (CONCAT('1', REPEAT('0', 80), '4'));
SET @saved_mode = @@sql_mode;
SET SESSION sql_mode = 'NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO';
INSERT INTO cast_result
SELECT CAST(CAST(s AS DECIMAL(4,1)) AS CHAR) FROM cast_source;
SELECT * FROM cast_result;
SET SESSION sql_mode = @saved_mode;
DROP TEMPORARY TABLE cast_result, cast_source;
```

## Verification

`StrictCast.RealPrefixWithBinaryPadding` checks NUL handling and truncation.
`StrictCast.DecimalExponent`, `StrictCast.DecimalShiftRounding` and
`StrictCast.DecimalShiftFullCarry` cover exponent parsing and rounding.
`StrictCast.DecimalWordLimit` covers the scale difference. Compare DOUBLE
results numerically because the serializers can use different exponent formats.
`StrictCast.CastMetadata` checks both UNION policies in one expression chain.
`ShortCircuit.StrictCastSkipsUnusedRows` selects and skips the same invalid input.
These tests exercise constructed requests and functions. Full FAST and DELTA
plans and the cost of filtering on production data require separate checks.

```sh
cmake-build-debug/dbms/gtests_dbms --gtest_filter='StrictCast.*:TestTidbConversion.*:DAGContextTest.ConversionErrorsFollowStatementFlags:ShortCircuit.*'
```
