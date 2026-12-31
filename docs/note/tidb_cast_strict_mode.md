# Numeric CASTs for refresh writes

[TiFlash #11463](https://github.com/pingcap/tiflash/pull/11463) provides the request policy
for pushed expressions. This part of the [refresh plan](https://github.com/windtalker/tidb/blob/docs/tiflash-strict-mode/docs/design/2026-12-16-tiflash-strict-mode/implementation.md)
covers integer and real conversions and the shared execution path for `tidb_cast`.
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

CAST reads the original column in place. Only conversions between two nullable
types need to check the input NULL map inside the loop. Conversions that can
fail or warn skip NULL rows, while simple numeric widening can process the
whole vector and reuse the map. For a non-nullable target, TiFlash checks a
nullable input once per block and rejects any NULL produced during conversion.

Short-circuited AND and OR expressions skip conversions that could throw on
unselected rows. Identity casts and integer conversions to Int64 or UInt64
can run on the whole block even under strict truncation handling, unless
they convert a nullable input to a non-nullable result.

## String to DOUBLE

TiFlash follows TiDB's [`getValidFloatPrefix`](https://github.com/pingcap/tidb/blob/edfca069d099534fdbc03c8dd6215d2a41fd5d28/pkg/types/convert.go#L702-L758).
When the scanner reaches NUL, it keeps the last complete numeric prefix.
For example, `BINARY(4)` pads `'2e+'` to `0x32652B00`, which casts to `2` without
a warning. An unpadded `'2e+'` or an invalid character before NUL triggers
truncation and fails a strict INSERT.

## Verification

`StrictCast.NullableInput` checks NULL propagation and reuse of the input NULL map.
`StrictCast.InputAndResultNullability` covers all four input and result combinations.
`StrictCast.NumericWhitespace` and `StrictCast.RealPrefixWithBinaryPadding`
check trailing whitespace, NUL padding and incomplete exponents.
Compare DOUBLE results numerically because the serializers can use different exponent formats.
`StrictCast.CastMetadata` checks both UNION policies in one expression chain.
`ShortCircuit.StrictCastSkipsUnusedRows` selects and skips the same invalid input.
These tests exercise constructed requests and functions. Full FAST and DELTA
plans and the cost of filtering on production data require separate checks.

```sh
cmake-build-debug/dbms/gtests_dbms --gtest_filter='StrictCast.*:TestTidbConversion.*:DAGContextTest.ConversionErrorsFollowStatementFlags:ShortCircuit.*'
```
