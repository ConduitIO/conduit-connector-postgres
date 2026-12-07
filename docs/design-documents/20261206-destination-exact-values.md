# Destination: refuse a value the column would store changed

## Summary

In the binary-protocol exec modes (`describe_exec`, the default, and `cache_statement`,
`cache_describe`) the destination stored a `float64` 2.5 in an `integer` column as 2, NaN as
0 and 2^63 as the int64 maximum, and acknowledged the record (#435). A delete keyed by 2.5
deleted the row with id 2. Separately, in every exec mode, pgx truncates a `time.Time` to the
microsecond. Both change the value without an error (invariant 6).

Decision: the destination refuses these values with the new code
`postgres.destination.value_not_representable`, which names the column and never quotes the
value. The batch fails, nothing of it is stored or acknowledged.

Tier 1. Roadmap: Phase 0 data-integrity floor (invariant 6). Addresses #435.

## Context

`formatValue` converted only `big.Rat`. A float went to pgx as it was. For an int2/int4/int8
parameter pgx calls `float64Wrapper.Int64Value`, which checks only `w > MaxInt64` and returns
`int64(w)`. Records carry floats whenever the payload is structured data built outside the
destination's raw-JSON path: every structured value that crossed the plugin protocol (a
protobuf `Value` holds numbers as doubles, ConduitIO/conduit#3100), a processor, an Avro
decode. The raw-JSON path already decodes with `UseNumber` into `jsonNumber`, whose
`Int64Value` refuses a fraction.

The delete path did not call `formatValue` at all, so a `big.Rat` key was not formatted
either.

## Research

Every probe ran the destination itself (`Destination.Write`) against the test stack's
Postgres 17.5 (`bitnamilegacy/postgresql-repmgr:17.5.0`) and the official `postgres:13`
(13.23), in all five exec modes, pgx v5.11.0, at `ac31873`. Postgres 13 and 17 gave identical
results for every row below.

| Value | Column | describe_exec, cache_* (before) | exec, simple_protocol (before) | After |
| --- | --- | --- | --- | --- |
| float64 2.5, -2.5, float32 2.5 | integer | 2, -2, 2 | 22P02 | refused, coded, all modes refuse |
| float64 NaN | integer | 0 | 22P02 | refused |
| float64 2^63 | bigint | 9223372036854775807 | 22003 | refused |
| float64 +Inf | bigint | pgx error | 22P02 | refused |
| float64 3, -2^53 | integer, bigint | 3, -2^53 | same | same |
| float64 2.5 | text | pgx encode error | 2.5 | unchanged |
| float64 2.5 / 0.1 | jsonb / numeric / double | 2.5 / 0.1 / 2.5 | same | unchanged |
| time 00:00:00.123456789 | timestamptz | .123456 | .123456 | refused |
| time 00:00:00.999999999 | timestamp | .999999 | .999999 | refused |
| []any{2.5, 3.0}, []float64{2.5} | int[] | {2,3}, {2} | 22P02 ([]float64); []any not encodable | refused |
| time 00:00:00.999999999 | jsonb, text | exact | not measured | unchanged in describing modes; refused in exec modes |
| float64 1.005, big.Rat 201/200, "1.005" | numeric(5,2) | 1.01 | 1.01 | unchanged (Postgres) |
| time .6 s, "...00.6" | timestamp(0) | :01 | :01 | unchanged (Postgres) |
| "abc  " | varchar(3), char(3) | abc | abc | unchanged (Postgres) |
| "abcd", "101" | varchar(3), bit varying(2) | 22001 | 22001 | unchanged (Postgres refuses) |
| float64 16777217, int64 16777217 | real | 16777216 | same | unchanged (Postgres) |
| int64 2^53+1 | double precision | 2^53 | same | unchanged (Postgres) |
| int64 70000 | smallint | pgx range error | 22003 | unchanged |
| time 23:00 | date | date only | same | unchanged (Postgres) |

The probe is not committed; the regression tests below cover every row that changed.

## Decision

The rule: **the destination stores what Postgres stores when that exact value is given to the
column's input function, or fails.** Anything the connector or pgx does on the client that
gives a different result is a bug to refuse. Rounding Postgres itself applies for the column's
declared precision (`numeric(p,s)`, `timestamp(p)`, `real`, `varchar(n)` trailing spaces) is
the declared type, the same for every client and every exec mode, and stays.

1. **Floats into integer columns.** `formatValue` wraps a `float64` or `float32` in
   `floatArg`, which implements the valuers pgx used for a float: `Int64Valuer` (exact or a
   `ValueNotRepresentableError`), `Float64Valuer` (the float, for real, double and numeric),
   and `driver.Valuer` (the float itself, for everything else: json/jsonb take it first, the
   text format with an unknown type takes it in exec and simple_protocol mode). It has no
   `TextValue`: pgx retries a parameter that failed in binary in the text format, and a
   `TextValuer` would turn the coded error into the server's 22P02 without the column.
   In exec and simple_protocol mode pgx sends the float as text and Postgres's integer input
   refuses a fraction itself; that is a refusal too, without the column name.
2. **Delete keys** go through `formatValue` like upsert values.
3. **Arrays and times, by column type.** A float inside an array, and a `time.Time`, reach
   pgx as they are, and only the column type decides whether pgx would change them. The
   destination does not know the column type before pgx encodes, so `registerExactCodecs`
   replaces six codecs on every connection (`destination_exact.go`): `int2`, `int4` and `int8`
   refuse a float that is not a whole number in the int64 range, and `timestamp`,
   `timestamptz` and `time` refuse a time with a part below a microsecond (Postgres stores at
   most microseconds; pgx truncates where Postgres's own input would round). Array codecs
   plan each element through the connection's type map by element OID, so `int[]`,
   `bigint[]`, `timestamptz[]` and the rest are covered, and a nested `[][]float64` into
   `int[][]` too. The check runs at `Encode`, never at `PlanEncode`: pgx memoizes one plan per
   Go type. `json`, `jsonb` and `text` columns keep a nanosecond time exactly, as on `main`.
   A codec cannot know the column, so `failWrite` fills it in from pgx's `args[N]` and the
   column list of the write (`nameUnnamedColumn`); without it the error says "a statement
   argument". In exec and simple_protocol mode pgx has no column type and encodes a time as
   `timestamptz` whatever the column, so a nanosecond time is refused there for every column
   (on `main` it was truncated, or refused by jsonb).
4. `withholdEncodeError` and `scrubExecError` keep a `ValueNotRepresentableError`'s message:
   it names the column and the reason, never the value. Every other encode error stays
   withheld.

Guards: `destination-float-to-integer-exact` (`floatArg.Int64Value`) and
`destination-exact-codec-check` (`checkedPlan.Encode`). `make guardmut` now scans
`destination.go` and `destination_exact.go` too.

## Alternatives

| Alternative | Why it lost |
| --- | --- |
| Convert every float to a `jsonNumber` (its shortest decimal) | No column name in the error, and for an integer-valued float above 2^53 the shortest decimal (2^60 is `1152921504606847000`) is not the float's value, so a bigint column in a binary mode would store a different integer than today. |
| Read each column's type and typmod from the catalog and check every value client side, including declared precision | The only consistent read is the schema guard's, which runs in the caching modes only; in `describe_exec` and exec a concurrent `ALTER` makes the check stale in either direction. It would also refuse every write that relies on `numeric(p,s)` rounding, which `20261012-destination-numeric-scale.md` kept deliberately. A separate decision (see Open question). |
| Round a sub-microsecond time to the microsecond as Postgres's input does | A second implementation of Postgres's rounding for each date/time type, which a test can only spot-check. Refusing is exact and loud, and such values are rare. |
| Leave the binary path and document it | A changed value is data loss under the October rules. |

## Failure modes

- **A pipeline that wrote fractional floats into integer columns starts failing.** Intended:
  those rows were stored wrong. The error names the column and says what to change (a column
  type that holds the value, or a rounding processor). The batch is not acknowledged, so
  after the fix nothing is lost; records before it were already stored truncated, which this
  change cannot repair.
- **A pipeline that writes `time.Now()`-style nanosecond times into timestamp columns starts
  failing.** Same: they were truncated. Truncate them to microseconds upstream.
- **A nested slice** into a multidimensional integer array is refused, but the batch error
  does not always keep the code (the generic withheld encode error is reported); `[]any` of
  `[]any` cannot be encoded by pgx for an array column at all, on `main` too.
- **A future pgx that stops planning array elements through the map** would bypass the
  codecs; `TestDestination_FloatArrayIntoIntegerArray` would then fail.
- **pgx changes its plan order** (for example prefers `driver.Valuer` over `Int64Valuer` for
  integer codecs). `TestDestination_FloatIntoIntegerColumn` writes to every integer type in
  every exec mode and fails if a fraction is stored.
- **A column type pgx cannot plan for a struct** (no codec, for example `money`): `floatArg`
  falls back to `driver.Valuer`, which hands pgx the float, the plan it used before.
- **exec / simple_protocol**: fail closed, but with the server's SQLSTATE and no column name.
- Crash mid-write: unchanged; the refusal happens before Sync, so nothing is committed.

## Upgrade and rollback

No configuration, protocol or state change. Upgrading can turn a pipeline that silently
truncated into one that fails with `postgres.destination.value_not_representable`; the
release note says so with the fix. Rolling back restores the truncation.

## Observability

The error, with the code and the column, in the pipeline error, the DLQ and the log. No metric
(the connector exposes none).

## Tests

- `TestFloatArg_Int64Value`, `TestFloatArg_ErrorDoesNotContainTheValue`, `TestExactCodecs`,
  `TestNameUnnamedColumn` (unit, guard mutation gate).
- `TestDestination_FloatIntoIntegerColumn` (all five exec modes): fractions, NaN, +Inf, 2^63
  into smallint/integer/bigint refused with no row left, coded and naming the column in the
  describing modes; whole floats exact; numeric, double and jsonb unchanged; a delete keyed by
  2.5 refused and row 2 kept.
- `TestDestination_SubMicrosecondTime` (all five exec modes): timestamp, timestamptz, time
  and timestamptz[] refused; jsonb and text store the nanoseconds exactly in the describing
  modes.
- `TestDestination_FloatArrayIntoIntegerArray` (all five exec modes): `[]any{2.5, 3.0}`,
  `[]float64{2.5}`, `[]float32{1.5}`, NaN into int[]/smallint[]/bigint[], and nested slices
  into int[][], refused with no row; whole-float arrays and float8[] unchanged.

Run on Postgres 17.5 and 13.23. With the `formatValue` change reverted, both integration tests
fail in the describing modes with the stored values from the table above ("fraction: i4
stored as 2", "NaN: i4 stored as 0", "2^63: i8 stored as 9223372036854775807", the delete
keyed 2.5 not refused), and the time test fails in all five modes. With the codecs disabled,
the array test fails in the describing modes with `[]any: ia stored as {2,3}`,
`[]float64: ia stored as {2}`, `[]float32: sa stored as {1}`, `bigint[] NaN: ba stored as
{0}`, `nested [][]float64: ia2 stored as {{1,2},{3,4}}`, and the time test with
`ts stored as 2026-12-06 12:00:00.999999` (also tstz, tm and tsa) in every mode.

## Open question (DeVaris)

Declared-precision rounding by Postgres (numeric scale, timestamp precision, `real`, trailing
spaces in `varchar(n)`) is kept as Postgres's semantics of the declared column type, per
`20261012-destination-numeric-scale.md`. Refusing it instead needs a consistent per-batch
typmod read in every exec mode (the schema guard in all modes) and would refuse every write
that relies on the rounding today. That is a product decision, not taken here.

## Related

- #435 (this bug), #402 (the int8 overflow on the same pgx path, raw JSON)
- `20261012-destination-numeric-scale.md` (Postgres applies the numeric scale)
- `docs/guard-markers.md`
