# TiDB CAST compatibility for refresh writes

This change builds on [TiFlash #11463](https://github.com/pingcap/tiflash/pull/11463).
It covers direct CAST evaluation in step 2 and the dependent `DATE()` check from step 3b of the
[refresh plan](https://github.com/windtalker/tidb/blob/0b2cb9b170cbbcc37c0d4140821387cceb3faaa9/docs/design/2026-12-16-tiflash-strict-mode/implementation.md).
The reference is TiDB's [vectorized CAST implementation](https://github.com/pingcap/tidb/blob/771b32305b29ccc04b47c0bc85395a396c3d604f/pkg/expression/builtin_cast_vec.go)
and its scalar equivalents. SQL checks used a local TiDB build at `e51a8506edf7`.

## Differences for review

| Input | TiDB | TiFlash | Reason |
| --- | --- | --- | --- |
| Stored `DATETIME(6)` value `9999-12-31 23:59:59.900000` cast to `DATETIME(0)` | Returns `10000-01-01 00:00:00` under both write policies | Raises a value error under both policies | The TiFlash year formatter indexes a two-digit lookup table using `year / 100`. Passing a five-digit year through to it is unsafe. Both engines return `100000101000000` for the signed integer target. |
| Loose write, text consisting of `1`, 80 zeros and `4`, cast to `DECIMAL(4,1)` and then to `CHAR` | Returns `4` as text | Returns `4.0` as text | Both retain the low 81 digits and get the numeric value 4. TiDB's overflowing `MyDecimal` loses its fractional digits. A TiFlash decimal column has one scale for all rows. This can affect a subsequent width check. |

The first row depends on the input already being a temporal column. Parsing the same
text directly as `DATETIME(0)` fails on a strict write and yields NULL on a loose write
in both engines. The following TiDB probe makes the intermediate values observable
without asking a destination DATETIME column to validate them again.

```sql
CREATE TEMPORARY TABLE cast_source (ts DATETIME(6), s VARCHAR(100));
CREATE TEMPORARY TABLE cast_result (dt VARCHAR(32), n BIGINT, d VARCHAR(32));
INSERT INTO cast_source VALUES
    ('9999-12-31 23:59:59.900000', CONCAT('1', REPEAT('0', 80), '4'));
SET @saved_mode = @@sql_mode;
SET SESSION sql_mode = 'NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO';
INSERT INTO cast_result
SELECT CAST(ts AS DATETIME(0)), CAST(ts AS SIGNED),
       CAST(CAST(s AS DECIMAL(4,1)) AS CHAR)
FROM cast_source;
SELECT * FROM cast_result;
SET SESSION sql_mode = @saved_mode;
DROP TEMPORARY TABLE cast_result, cast_source;
```

## Request assumptions

TiDB pushes `DATE(bigint_col)` as `Date(CastIntAsTime(bigint_col))`. With an
explicit SQL mode, the inner CAST preserves integer zero as a zero DATETIME.
`DATE()` checks the full value before discarding the time. `NO_ZERO_DATE`
rejects an all-zero value. `NO_ZERO_IN_DATE` rejects a nonzero value with
month or day zero. The statement flags determine whether a rejected value
produces NULL or raises an error.

Older requests can omit `sql_mode`. For these requests the nullable integer
to time CAST keeps its previous NULL result for zero. An explicit mode of
`0` allows the zero date. `StrictCast.DateAfterIntegerCast` covers both cases.

The tests supply the effective flags, SQL mode and packet limit. They use nullable
output types for invalid temporal input and for a binary result that exceeds the
packet limit. With a non-nullable output type TiFlash cannot represent the loose
NULL result and would leave a zero time or empty string. Check the serialized
field types when validating real refresh plans.

The planner conservatively treats ordinary CASTs as potentially throwing under
the strict truncation policy, including conversions that are safe for every
value of a particular source type. A partially selected block can therefore
incur extra filtering. The tests check which rows execute. They do not quantify
the cost on production data.

## Verification

Use an INSERT policy with the request's SQL mode and resolved statement flags.
For strict writes enable `STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO`.
For loose writes remove `STRICT_TRANS_TABLES` and set `TRUNCATE_AS_WARNING` and
`IGNORE_ZERO_IN_DATE`. Date tests also cover strict mode alone and strict mode
with `ALLOW_INVALID_DATES`.

For recoverable truncation errors, `IGNORE_TRUNCATE` takes precedence over
`TRUNCATE_AS_WARNING` and suppresses the warning. `DAGContextTest.ConversionErrorsFollowStatementFlags`
checks both flags independently and together.

```sh
cmake-build-debug/dbms/gtests_dbms --gtest_filter='StrictCast.*:TestTidbConversion.*:TestMyTime.*:DAGContextTest.*:TestCastAsJson.*:TestCastJsonAsString.*:Vector.*:ShortCircuit.*'
```

For a separate local comparison, the TiDB side evaluated `INSERT ... SELECT`
from stored columns. The TiFlash side used constructed requests and the
corresponding direct functions. Of 1,036 distinct source, target, input and mode
combinations, both sides produced 677 values, 43 NULLs and 316 errors. Compare
numeric targets numerically. The TiFlash test serializer used exponent notation
for eight DOUBLE results that TiDB rendered in fixed notation. Five DECIMAL
results had the scale difference described above. The counts exclude the
stored year overflow and the follow-up casts to CHAR.

The direct tests compare errors, NULLs and values, including signedness, decimal
scale, Unicode width, binary padding and fractional carry. The two differences
in data representation are covered by `StrictCast.TemporalRounding` and
`StrictCast.DecimalWordLimit`. The mask tests select and skip the same malformed
input to `CastStringAsReal`, the conversion feeding `SUM(txt)`. Replaying full FAST
and DELTA plans against a cluster and validating session time zone transitions
remain separate checks.
