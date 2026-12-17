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
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// TestRatArg_Holds pins what each kind of column does with a decimal,
// without a server.
func TestRatArg_Holds(t *testing.T) {
	rat := func(s string) *big.Rat {
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			t.Fatalf("bad rational %q", s)
		}
		return r
	}
	for _, tc := range []struct {
		name string
		kind ratKind
		in   string
		ok   bool
	}{
		{"numeric takes a fraction", ratNumeric, "1/3", true},
		{"integer takes a whole value", ratInteger, "42", true},
		{"integer refuses a fraction", ratInteger, "5/2", false},
		{"integer refuses beyond int64", ratInteger, "9223372036854775808", false},
		{"oid takes a whole value", ratOID, "7", true},
		{"oid refuses a negative value", ratOID, "-1", false},
		{"oid refuses beyond uint32", ratOID, "4294967296", false},
		{"float8 takes 0.1 (its float prints as 0.1)", ratFloat64, "1/10", true},
		{"float8 refuses 1/3", ratFloat64, "1/3", false},
		{"float4 takes 0.5", ratFloat32, "1/2", true},
		{"float4 refuses 16777217", ratFloat32, "16777217", false},
		{"float8 takes 16777217", ratFloat64, "16777217", true},
		{"float8 refuses 2^1100 (infinite as a float)", ratFloat64, "1" + strings.Repeat("0", 400), false},
		{"text takes an exact fraction", ratText, "5/2", true},
		{"text refuses 1/3 (it would be truncated)", ratText, "1/3", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			a := ratArg{column: "amt", r: rat(tc.in)}
			is.Equal(a.holds(tc.kind), tc.ok)
			if !tc.ok {
				is.True(!strings.Contains(a.reason(tc.kind), tc.in)) // never the value
			} else {
				_, err := a.value(tc.kind)
				is.NoErr(err)
			}
		})
	}
	is.New(t).True(!ratArg{column: "amt"}.holds(ratNumeric)) // a nil decimal is refused, not sent as an empty string
}

// TestDestination_DecimalByColumnType is the regression test for #540: a
// decimal is stored in the column types that hold it unchanged, and refused,
// with nothing written and nothing acknowledged, in every other. Before the
// fix every row below was stored (boolean true, a date, the bytes of "2.5").
//
// Invariant 6: schema handling never silently mangles data.
func TestDestination_DecimalByColumnType(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	d := openNumericDestination(ctx, t, "")

	const (
		stored  = "stored"
		typeErr = ErrorCodeDestinationNumericColumnType
		valErr  = ErrorCodeDestinationValueNotRepresentable
	)
	rat := big.NewRat
	for _, tc := range []struct {
		colType string
		in      *big.Rat
		want    string // stored text, or the error code
		store   string
	}{
		// Accepted.
		{"numeric(12,2)", rat(1, 3), stored, "0.33"},
		{"numeric", rat(25, 10), stored, "2.5"},
		{"smallint", rat(42, 1), stored, "42"},
		{"integer", rat(42, 1), stored, "42"},
		{"bigint", rat(9007199254740993, 1), stored, "9007199254740993"},
		{"double precision", rat(1, 10), stored, "0.1"},
		{"real", rat(1, 2), stored, "0.5"},
		{"text", rat(5, 2), stored, "2.5"},
		{"varchar(10)", rat(5, 2), stored, "2.5"},
		{"char(4)", rat(5, 2), stored, "2.5"},
		{"oid", rat(7, 1), stored, "7"},
		// Refused for their type: the column does not store a number as a number.
		{"boolean", rat(1, 1), typeErr, ""},
		{"date", rat(20261012, 1), typeErr, ""},
		{"timestamp", rat(20261012, 1), typeErr, ""},
		{"timestamptz", rat(20261012, 1), typeErr, ""},
		{"interval", rat(12345, 1), typeErr, ""},
		{"bytea", rat(5, 2), typeErr, ""},
		{"money", rat(1, 3), typeErr, ""},
		{"jsonb", rat(1, 4), typeErr, ""},
		{"json", rat(1, 4), typeErr, ""},
		{"bit(3)", rat(101, 1), typeErr, ""},
		{"inet", rat(1, 1), typeErr, ""},
		// Refused for their value: the type is fine, this number does not fit it.
		{"integer", rat(5, 2), valErr, ""},
		{"real", rat(16777217, 1), valErr, ""},
		{"double precision", rat(1, 3), valErr, ""},
		{"text", rat(1, 3), valErr, ""},
		{"oid", rat(-1, 1), valErr, ""},
	} {
		t.Run(fmt.Sprintf("%s takes %s: %s", tc.colType, tc.in.RatString(), tc.want), func(t *testing.T) {
			is := is.New(t)
			table := strings.ToLower(test.RandomIdentifier(t))
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt %s)`, table, tc.colType))
			is.NoErr(err)
			t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })

			werr := writeAmount(ctx, d, table, 1, tc.in)
			var n int
			is.NoErr(conn.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %q`, table)).Scan(&n))
			if tc.want == stored {
				is.NoErr(werr)
				is.Equal(amountText(ctx, t, conn, fmt.Sprintf("%q", table), 1), tc.store)
				return
			}
			is.True(werr != nil) // nothing is acknowledged
			is.Equal(n, 0)       // and nothing is written
			is.True(strings.Contains(werr.Error(), tc.want+": "))
			is.True(strings.Contains(werr.Error(), `"amt"`))         // names the column
			is.True(strings.Contains(werr.Error(), "Fix: "))         // and the remedy
			is.True(!strings.Contains(werr.Error(), tc.in.String())) // never the value
			if tc.want == typeErr {
				var typ string
				is.NoErr(conn.QueryRow(ctx, `SELECT pg_catalog.format_type(atttypid, NULL) FROM pg_attribute WHERE attrelid = $1::regclass AND attname = 'amt'`,
					fmt.Sprintf("%q", table)).Scan(&typ))
				is.True(strings.Contains(werr.Error(), fmt.Sprintf("type %q", typ))) // names the column's type
			}
		})
	}
}

// TestDestination_DecimalExecMode: the exec query exec mode describes no
// parameter types, so a decimal cannot be bound by its column's type and is
// refused, never guessed (#540).
func TestDestination_DecimalExecMode(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	table := strings.ToLower(test.RandomIdentifier(t))
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt numeric(12,2))`, table))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })

	d := openNumericDestinationWith(ctx, t, "&default_query_exec_mode=exec")
	werr := writeAmount(ctx, d, table, 1, big.NewRat(5, 2))
	is.True(werr != nil)
	is.True(strings.Contains(werr.Error(), ErrorCodeDestinationNumericColumnType+": "))
	is.True(strings.Contains(werr.Error(), "could not be resolved"))
	var n int
	is.NoErr(conn.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %q`, table)).Scan(&n))
	is.Equal(n, 0)
}

// TestDestination_DecimalNullStaysNull: a nil decimal is a refused value, not
// an empty string sent to the column.
func TestDestination_DecimalNilIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	table := strings.ToLower(test.RandomIdentifier(t))
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt numeric)`, table))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })
	d := openNumericDestination(ctx, t, "")
	var nilRat *big.Rat
	is.True(writeAmount(ctx, d, table, 1, nilRat) != nil)
}
