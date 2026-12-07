// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/matryer/is"
)

// destinationExecModes are the values of default_query_exec_mode the
// destination supports. The first three describe the statement, so pgx
// encodes each argument for its column's type; exec and simple_protocol send
// text with no type, and Postgres parses it for the column.
var destinationExecModes = []string{"cache_statement", "cache_describe", "describe_exec", "exec", "simple_protocol"}

// describedExecMode reports whether pgx encodes arguments for the column type
// in mode, which is where the destination's own coded error is raised.
func describedExecMode(mode string) bool {
	return mode != "exec" && mode != "simple_protocol"
}

// TestFloatArg_Int64Value is the unit half of #435: an integer column takes a
// float only when it is a whole number in the int64 range.
func TestFloatArg_Int64Value(t *testing.T) {
	ok := []struct {
		f    float64
		bits int
		want int64
	}{
		{3, 64, 3},
		{-3, 64, -3},
		{0, 64, 0},
		{math.Copysign(0, -1), 64, 0},
		{-(1 << 63), 64, math.MinInt64},
		{1 << 62, 64, 1 << 62},
		{float64(float32(16777216)), 32, 16777216},
	}
	for _, c := range ok {
		got, err := floatArg{column: "n", f: c.f, bits: c.bits}.Int64Value()
		if err != nil || !got.Valid || got.Int64 != c.want {
			t.Errorf("Int64Value(%v) = %v, %v; want %d", c.f, got, err, c.want)
		}
	}

	refused := map[float64]string{
		2.5:                         "fractional part",
		-2.5:                        "fractional part",
		0.1:                         "fractional part",
		1 << 63:                     "int64 range",
		-(1 << 63) * 2:              "int64 range",
		math.MaxFloat64:             "int64 range",
		math.NaN():                  "NaN",
		math.Inf(1):                 "infinite",
		math.Inf(-1):                "infinite",
		math.SmallestNonzeroFloat64: "fractional part",
	}
	for f, reason := range refused {
		_, err := floatArg{column: "n", f: f, bits: 64}.Int64Value()
		var vnr *ValueNotRepresentableError
		if !errors.As(err, &vnr) {
			t.Errorf("Int64Value(%v): err = %v, want a ValueNotRepresentableError", f, err)
			continue
		}
		if vnr.Column != "n" || !strings.Contains(vnr.Reason, reason) {
			t.Errorf("Int64Value(%v): %+v, want column n and a reason with %q", f, vnr, reason)
		}
		if !strings.HasPrefix(err.Error(), ErrorCodeDestinationValueNotRepresentable+": ") {
			t.Errorf("Int64Value(%v): %q does not start with the code", f, err)
		}
	}

	// Every other valuer passes the float through unchanged.
	v := floatArg{column: "n", f: 2.5, bits: 64}
	f8, err := v.Float64Value()
	if err != nil || f8.Float64 != 2.5 {
		t.Errorf("Float64Value = %v, %v", f8, err)
	}
	dv, err := v.Value()
	if err != nil || dv != 2.5 {
		t.Errorf("Value = %v, %v", dv, err)
	}
	dv, err = floatArg{column: "n", f: float64(float32(0.1)), bits: 32}.Value()
	if err != nil || dv != float32(0.1) {
		t.Errorf("Value of a float32 = %#v, %v; want float32(0.1)", dv, err)
	}
}

// The error reaches the DLQ, the API and logs: it names the column, never
// the value.
func TestFloatArg_ErrorDoesNotContainTheValue(t *testing.T) {
	_, err := floatArg{column: "price", f: 1234.5678, bits: 64}.Int64Value()
	is := is.New(t)
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), `column "price"`))
	is.True(!strings.Contains(err.Error(), "1234"))
	// The scrubbing of encode errors keeps it.
	is.Equal(withholdEncodeError(fmt.Errorf("failed to encode args[1]: %w", err)).Error(), err.Error())
	is.Equal(scrubExecError(fmt.Errorf("unable to encode: %w", err)).Error(), err.Error())
}

// TestExactCodecs is the unit half of the codec checks: a float into an
// integer codec (bare, or as an array element) and a sub-microsecond time into
// a timestamp, timestamptz or time codec are refused; json, jsonb and text, and
// exact values, are not.
func TestExactCodecs(t *testing.T) {
	m := pgtype.NewMap()
	registerExactCodecs(m)
	nanos := time.Date(2026, 12, 6, 12, 0, 0, 999999999, time.UTC)
	micros := time.Date(2026, 12, 6, 12, 0, 0, 999999000, time.UTC)
	refused := []struct {
		name string
		oid  uint32
		v    any
	}{
		{"float into int4", pgtype.Int4OID, 2.5},
		{"float32 into int2", pgtype.Int2OID, float32(1.5)},
		{"NaN into int8", pgtype.Int8OID, math.NaN()},
		{"[]any into int4[]", pgtype.Int4ArrayOID, []any{2.5, 3.0}},
		{"[]float64 into int8[]", pgtype.Int8ArrayOID, []float64{2.5}},
		{"time into timestamp", pgtype.TimestampOID, nanos},
		{"time into timestamptz", pgtype.TimestamptzOID, nanos},
		{"*time into timestamptz", pgtype.TimestamptzOID, &nanos},
		{"[]time into timestamptz[]", pgtype.TimestamptzArrayOID, []time.Time{micros, nanos}},
	}
	for _, c := range refused {
		for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			_, err := m.Encode(c.oid, format, c.v, nil)
			var vnr *ValueNotRepresentableError
			if !errors.As(err, &vnr) {
				t.Errorf("%s (format %d): err = %v, want a ValueNotRepresentableError", c.name, format, err)
			}
		}
	}
	accepted := []struct {
		name string
		oid  uint32
		v    any
	}{
		{"whole float into int4", pgtype.Int4OID, 3.0},
		{"whole []float64 into int4[]", pgtype.Int4ArrayOID, []float64{2, 3}},
		{"fraction into float8[]", pgtype.Float8ArrayOID, []float64{2.5}},
		{"fraction into numeric", pgtype.NumericOID, 2.5},
		{"microsecond time into timestamptz", pgtype.TimestamptzOID, micros},
		{"nanosecond time into jsonb", pgtype.JSONBOID, nanos},
		{"nanosecond time into json", pgtype.JSONOID, nanos},
	}
	for _, c := range accepted {
		if _, err := m.Encode(c.oid, pgtype.BinaryFormatCode, c.v, nil); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestNameUnnamedColumn(t *testing.T) {
	is := is.New(t)
	err := fmt.Errorf("failed to encode args[1]: %w", &ValueNotRepresentableError{Reason: "r"})
	nameUnnamedColumn(err, []string{"id", "amounts"})
	// failWrite reports it through withholdEncodeError, which prints the
	// ValueNotRepresentableError itself.
	is.True(strings.Contains(withholdEncodeError(err).Error(), `column "amounts"`))
	other := fmt.Errorf("failed to encode args[7]: %w", &ValueNotRepresentableError{Reason: "r"})
	nameUnnamedColumn(other, []string{"id"})
	is.True(strings.Contains(withholdEncodeError(other).Error(), "a statement argument"))
}

// openExecModeDestination opens a destination writing to table with the given
// default_query_exec_mode.
func openExecModeDestination(ctx context.Context, t *testing.T, table, mode string) sdk.Destination {
	t.Helper()
	is := is.New(t)
	d := NewDestination()
	err := sdk.Util.ParseConfig(ctx, map[string]string{
		"url":   test.RegularConnString + "&default_query_exec_mode=" + mode,
		"table": table,
	}, d.Config(), Connector.NewSpecification().DestinationParams)
	is.NoErr(err)
	is.NoErr(d.Open(ctx))
	t.Cleanup(func() { is.NoErr(d.Teardown(ctx)) })
	return d
}

func writeOne(ctx context.Context, d sdk.Destination, op opencdc.Operation, key, payload opencdc.StructuredData) error {
	_, err := d.Write(ctx, []opencdc.Record{{
		Position:  opencdc.Position("p"),
		Operation: op,
		Key:       key,
		Payload:   opencdc.Change{After: payload},
	}})
	return err
}

// columnText returns the text of column col of the row with the given id, or
// "<no row>".
func columnText(ctx context.Context, t *testing.T, conn *pgx.Conn, table, col string, id int) string {
	t.Helper()
	var got *string
	err := conn.QueryRow(ctx, fmt.Sprintf("SELECT %s::text FROM %s WHERE id = $1", quoteIdent(col), quoteIdent(table)), id).Scan(&got)
	if errors.Is(err, pgx.ErrNoRows) {
		return "<no row>"
	}
	is.New(t).NoErr(err)
	if got == nil {
		return "<null>"
	}
	return *got
}

// TestDestination_FloatIntoIntegerColumn is the regression test for #435: in
// the binary-protocol exec modes a float64 2.5 was stored in an integer column
// as 2 (NaN as 0, 2^63 as the int64 maximum), and acknowledged. Every exec
// mode must refuse it now; the describing modes with the coded error naming
// the column, exec and simple_protocol with Postgres's own refusal.
func TestDestination_FloatIntoIntegerColumn(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	refused := []struct {
		name string
		col  string
		v    any
	}{
		{"fraction", "i4", 2.5},
		{"negative fraction", "i4", -2.5},
		{"float32 fraction", "i4", float32(2.5)},
		{"smallint fraction", "i2", 1.5},
		{"bigint fraction", "i8", 0.5},
		{"NaN", "i4", math.NaN()},
		{"+Inf", "i8", math.Inf(1)},
		{"2^63", "i8", float64(1 << 63)},
	}
	for _, mode := range destinationExecModes {
		t.Run(mode, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id int PRIMARY KEY, i2 smallint, i4 integer, i8 bigint,
				num numeric, f8 double precision, j jsonb)`, table))
			is.NoErr(err)
			d := openExecModeDestination(ctx, t, table, mode)

			for i, c := range refused {
				id := 100 + i
				err := writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": id}, opencdc.StructuredData{c.col: c.v})
				if err == nil {
					t.Errorf("%s: %s stored as %s, want the write refused", c.name, c.col, columnText(ctx, t, conn, table, c.col, id))
					continue
				}
				if got := columnText(ctx, t, conn, table, c.col, id); got != "<no row>" {
					t.Errorf("%s: the refused write left a row (%s)", c.name, got)
				}
				if describedExecMode(mode) {
					if !strings.Contains(err.Error(), ErrorCodeDestinationValueNotRepresentable) ||
						!strings.Contains(err.Error(), fmt.Sprintf("column %q", c.col)) {
						t.Errorf("%s: error %q has no %s for column %q", c.name, err, ErrorCodeDestinationValueNotRepresentable, c.col)
					}
				}
			}

			// Whole floats are exact, and every other column type stores the
			// float as before.
			is.NoErr(writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 1}, opencdc.StructuredData{
				"i2": 7.0, "i4": float32(-3), "i8": -9007199254740992.0, "num": 2.5, "f8": 2.5, "j": 2.5,
			}))
			for col, want := range map[string]string{"i2": "7", "i4": "-3", "i8": "-9007199254740992", "num": "2.5", "f8": "2.5", "j": "2.5"} {
				is.Equal(columnText(ctx, t, conn, table, col, 1), want) // col
			}
			if describedExecMode(mode) {
				// -2^63 is a float64 and an int64. (exec and simple_protocol
				// send pgx's shortest decimal, -9223372036854776000, which
				// Postgres refuses as out of range: also not a changed value.)
				is.NoErr(writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 3}, opencdc.StructuredData{"i8": -9223372036854775808.0}))
				is.Equal(columnText(ctx, t, conn, table, "i8", 3), "-9223372036854775808")
			}

			// A delete keyed by a float must not match the row of its
			// truncation: before the fix, a delete keyed 2.5 deleted id 2.
			_, err = conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id) VALUES (2)", quoteIdent(table)))
			is.NoErr(err)
			err = writeOne(ctx, d, opencdc.OperationDelete, opencdc.StructuredData{"id": 2.5}, nil)
			is.True(err != nil) // a delete keyed 2.5 must be refused
			is.Equal(columnText(ctx, t, conn, table, "id", 2), "2")
		})
	}
}

// TestDestination_SubMicrosecondTime: pgx truncated a time.Time to the
// microsecond (12:00:00.999999999 stored as 12:00:00.999999) for timestamp,
// timestamptz and time columns; it is refused there now (#435). A json, jsonb
// or text column stores it exactly in the describing modes, as before. In exec
// and simple_protocol mode pgx has no column type and encodes a time as
// timestamptz (truncated) whatever the column, so it is refused for every
// column there.
func TestDestination_SubMicrosecondTime(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	nanos := time.Date(2026, 12, 6, 12, 0, 0, 999999999, time.UTC)
	for _, mode := range destinationExecModes {
		t.Run(mode, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id int PRIMARY KEY, ts timestamp, tstz timestamptz,
				tm time, tsa timestamptz[], j jsonb, tx text)`, table))
			is.NoErr(err)
			d := openExecModeDestination(ctx, t, table, mode)

			for i, c := range []struct {
				col string
				v   any
			}{{"ts", nanos}, {"tstz", nanos}, {"tm", nanos}, {"tsa", []time.Time{nanos}}} {
				err := writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 10 + i}, opencdc.StructuredData{c.col: c.v})
				if err == nil {
					t.Errorf("%s stored as %s, want the write refused", c.col, columnText(ctx, t, conn, table, c.col, 10+i))
					continue
				}
				is.True(strings.Contains(err.Error(), ErrorCodeDestinationValueNotRepresentable))
				if describedExecMode(mode) {
					is.True(strings.Contains(err.Error(), fmt.Sprintf("column %q", c.col))) // the column is named
				}
				is.Equal(columnText(ctx, t, conn, table, c.col, 10+i), "<no row>")
			}

			micros := nanos.Truncate(time.Microsecond)
			is.NoErr(writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 1}, opencdc.StructuredData{"ts": micros, "tstz": micros}))
			is.Equal(columnText(ctx, t, conn, table, "ts", 1), "2026-12-06 12:00:00.999999")

			if !describedExecMode(mode) {
				return
			}
			is.NoErr(writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 2}, opencdc.StructuredData{"j": nanos, "tx": nanos}))
			is.Equal(columnText(ctx, t, conn, table, "j", 2), `"2026-12-06T12:00:00.999999999Z"`)
			is.True(strings.Contains(columnText(ctx, t, conn, table, "tx", 2), "999999999"))
		})
	}
}

// TestDestination_FloatArrayIntoIntegerArray: floats inside arrays reached
// pgx as they were, and the binary modes stored []any{2.5, 3.0} in an int[]
// column as {2,3} (#435 review). Every exec mode must refuse them; whole
// floats and float columns are unchanged.
func TestDestination_FloatArrayIntoIntegerArray(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	refused := []struct {
		name string
		col  string
		v    any
	}{
		{"[]any", "ia", []any{2.5, 3.0}},
		{"[]float64", "ia", []float64{2.5}},
		{"[]float32", "sa", []float32{1.5}},
		{"bigint[] NaN", "ba", []float64{math.NaN()}},
		{"nested [][]float64", "ia2", [][]float64{{1, 2}, {3, 4.5}}},
		{"nested []any", "ia2", []any{[]any{1.0, 2.0}, []any{3.0, 4.5}}},
	}
	for _, mode := range destinationExecModes {
		t.Run(mode, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id int PRIMARY KEY, ia int[], sa smallint[], ba bigint[],
				ia2 int[][], fa float8[])`, table))
			is.NoErr(err)
			d := openExecModeDestination(ctx, t, table, mode)

			for i, c := range refused {
				id := 100 + i
				err := writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": id}, opencdc.StructuredData{c.col: c.v})
				if err == nil {
					t.Errorf("%s: %s stored as %s, want the write refused", c.name, c.col, columnText(ctx, t, conn, table, c.col, id))
					continue
				}
				if got := columnText(ctx, t, conn, table, c.col, id); got != "<no row>" {
					t.Errorf("%s: the refused write left a row (%s)", c.name, got)
				}
				// Nested slices are refused too, but not always with the code:
				// pgx cannot encode []any of []any for an array column at all
				// (main too), and the batch error of a nested [][]float64 does
				// not keep the codec's error (the generic, withheld encode
				// error is reported).
				if describedExecMode(mode) && !strings.HasPrefix(c.name, "nested") && (!strings.Contains(err.Error(), ErrorCodeDestinationValueNotRepresentable) ||
					!strings.Contains(err.Error(), fmt.Sprintf("column %q", c.col))) {
					t.Errorf("%s: error %q has no %s for column %q", c.name, err, ErrorCodeDestinationValueNotRepresentable, c.col)
				}
			}

			is.NoErr(writeOne(ctx, d, opencdc.OperationCreate, opencdc.StructuredData{"id": 1}, opencdc.StructuredData{
				"ia": []float64{2, 3}, "ba": []float64{1, -9007199254740992}, "fa": []float64{2.5},
			}))
			is.Equal(columnText(ctx, t, conn, table, "ia", 1), "{2,3}")
			is.Equal(columnText(ctx, t, conn, table, "ba", 1), "{1,-9007199254740992}")
			is.Equal(columnText(ctx, t, conn, table, "fa", 1), "{2.5}")
		})
	}
}
