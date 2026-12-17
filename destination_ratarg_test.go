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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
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

// decimalModes are the query exec modes a decimal is bound in: the default
// (describe_exec), the two that cache parameter types, and the two that
// describe none, where the column types come from the catalog.
var decimalModes = []string{"", "cache_statement", "cache_describe", "exec", "simple_protocol"}

func modeName(m string) string {
	if m == "" {
		return "describe_exec"
	}
	return m
}

// TestDestination_DecimalByColumnType is the regression test for #540: a
// decimal is stored in the column types that hold it unchanged, and refused,
// with nothing written and nothing acknowledged, in every other, in every query
// exec mode. Before the fix every refused row below was stored (boolean true,
// a date, the bytes of "2.5", \<ratArg\>\</ratArg\> in an xml column).
//
// Invariant 6: schema handling never silently mangles data.
func TestDestination_DecimalByColumnType(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	// Domains and an enum, named per run.
	id := strings.ToLower(test.RandomIdentifier(t))
	domNum, domNested, domBool, enum := id+"_dnum", id+"_dnest", id+"_dbool", id+"_enum"
	for _, ddl := range []string{
		fmt.Sprintf(`CREATE DOMAIN %q AS numeric(12,2)`, domNum),
		fmt.Sprintf(`CREATE DOMAIN %q AS %q`, domNested, domNum),
		fmt.Sprintf(`CREATE DOMAIN %q AS boolean`, domBool),
		fmt.Sprintf(`CREATE TYPE %q AS ENUM ('1', '2')`, enum),
	} {
		_, err := conn.Exec(ctx, ddl)
		is.New(t).NoErr(err)
	}
	t.Cleanup(func() {
		for _, drop := range []string{
			fmt.Sprintf(`DROP DOMAIN %q`, domNested), fmt.Sprintf(`DROP DOMAIN %q`, domNum),
			fmt.Sprintf(`DROP DOMAIN %q`, domBool), fmt.Sprintf(`DROP TYPE %q`, enum),
		} {
			_, _ = conn.Exec(ctx, drop)
		}
	})

	const (
		stored  = "stored"
		typeErr = ErrorCodeDestinationNumericColumnType
		valErr  = ErrorCodeDestinationValueNotRepresentable
	)
	rat := big.NewRat
	cases := []struct {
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
		{domNum, rat(5, 2), stored, "2.50"},    // a domain over numeric takes it as numeric
		{domNested, rat(1, 3), stored, "0.33"}, // and a domain over that one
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
		{"xml", rat(5, 2), typeErr, ""}, // pgx's xml codec marshals any Go value: <ratArg></ratArg>
		{"bit(3)", rat(101, 1), typeErr, ""},
		{"inet", rat(1, 1), typeErr, ""},
		{enum, rat(1, 1), typeErr, ""},
		{domBool, rat(1, 1), typeErr, ""}, // a domain over a type that takes none
		// Refused for their value: the type is fine, this number does not fit it.
		{"integer", rat(5, 2), valErr, ""},
		{"real", rat(16777217, 1), valErr, ""},
		{"double precision", rat(1, 3), valErr, ""},
		{"text", rat(1, 3), valErr, ""},
		{"oid", rat(-1, 1), valErr, ""},
		{domNum, rat(1, 3), stored, "0.33"},
	}

	for _, mode := range decimalModes {
		extra := ""
		if mode != "" {
			extra = "&default_query_exec_mode=" + mode
		}
		d := openNumericDestinationWith(ctx, t, extra)
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s: %s takes %s: %s", modeName(mode), tc.colType, tc.in.RatString(), tc.want), func(t *testing.T) {
				is := is.New(t)
				table := strings.ToLower(test.RandomIdentifier(t))
				_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt %s)`, table, columnType(tc.colType)))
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
}

// columnType quotes a domain or enum name used as a column type, and leaves a
// built-in type as it is.
func columnType(t string) string {
	if strings.Contains(t, "_dnum") || strings.Contains(t, "_dnest") || strings.Contains(t, "_dbool") || strings.Contains(t, "_enum") {
		return fmt.Sprintf("%q", t)
	}
	return t
}

// TestDestination_DecimalExecMode: the exec and simple_protocol modes send no
// parameter types, so a decimal is bound by the column types read from the
// catalog. It is stored where the type takes it, refused where the type does
// not or the column cannot be found, and the types are read again after an
// ALTER, never guessed (#540).
func TestDestination_DecimalExecMode(t *testing.T) {
	for _, mode := range []string{"exec", "simple_protocol"} {
		t.Run(mode, func(t *testing.T) {
			is := is.New(t)
			ctx := test.Context(t)
			conn := test.ConnectSimple(ctx, t, test.RegularConnString)
			table := strings.ToLower(test.RandomIdentifier(t))
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt numeric(12,2), other int)`, table))
			is.NoErr(err)
			t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })
			d := openNumericDestinationWith(ctx, t, "&default_query_exec_mode="+mode)
			count := func() int {
				var n int
				is.NoErr(conn.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %q`, table)).Scan(&n))
				return n
			}

			// A numeric column takes it, with its own scale.
			is.NoErr(writeAmount(ctx, d, table, 1, big.NewRat(5, 2)))
			is.Equal(amountText(ctx, t, conn, fmt.Sprintf("%q", table), 1), "2.50")

			// A column that does not exist cannot be resolved: refused, never guessed.
			werr := writeField(ctx, d, table, 2, "nosuchcolumn", big.NewRat(5, 2))
			is.True(werr != nil)
			is.True(strings.Contains(werr.Error(), ErrorCodeDestinationNumericColumnType+": "))
			is.True(strings.Contains(werr.Error(), "could not be resolved"))

			// A column that takes no decimal is refused, naming its type.
			_, err = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q ADD COLUMN flag boolean`, table))
			is.NoErr(err)
			werr = writeField(ctx, d, table, 3, "flag", big.NewRat(1, 1))
			is.True(werr != nil)
			is.True(strings.Contains(werr.Error(), ErrorCodeDestinationNumericColumnType+": "))
			is.True(strings.Contains(werr.Error(), `type "boolean"`))

			// A value the type cannot hold is refused too.
			werr = writeField(ctx, d, table, 4, "other", big.NewRat(5, 2))
			is.True(werr != nil)
			is.True(strings.Contains(werr.Error(), ErrorCodeDestinationValueNotRepresentable+": "))

			is.Equal(count(), 1) // only the first record was written

			// ALTER on the running destination: the column types are read again.
			_, err = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q ALTER COLUMN amt TYPE boolean USING amt <> 0`, table))
			is.NoErr(err)
			werr = writeAmount(ctx, d, table, 5, big.NewRat(1, 1))
			is.True(werr != nil)
			is.True(strings.Contains(werr.Error(), ErrorCodeDestinationNumericColumnType+": "))
			is.Equal(count(), 1)
		})
	}
}

// TestDestination_DecimalAlterToRefusedType: a column altered to a type that
// takes no decimal while the destination runs, in every mode, makes the next
// write fail closed: nothing is written or acknowledged, whether the statement
// was cached or described again (#540).
func TestDestination_DecimalAlterToRefusedType(t *testing.T) {
	for _, mode := range decimalModes {
		t.Run(modeName(mode), func(t *testing.T) {
			is := is.New(t)
			ctx := test.Context(t)
			conn := test.ConnectSimple(ctx, t, test.RegularConnString)
			table := strings.ToLower(test.RandomIdentifier(t))
			_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt numeric)`, table))
			is.NoErr(err)
			t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })
			extra := ""
			if mode != "" {
				extra = "&default_query_exec_mode=" + mode
			}
			d := openNumericDestinationWith(ctx, t, extra)

			is.NoErr(writeAmount(ctx, d, table, 1, big.NewRat(1, 1))) // prepares and caches the statement
			_, err = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q ALTER COLUMN amt TYPE boolean USING amt <> 0`, table))
			is.NoErr(err)

			werr := writeAmount(ctx, d, table, 2, big.NewRat(1, 1))
			is.True(werr != nil)
			var n int
			is.NoErr(conn.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %q`, table)).Scan(&n))
			is.Equal(n, 1) // the second record was not written
			if mode == "" || mode == "exec" || mode == "simple_protocol" {
				// The types are described or read again: the coded refusal. The
				// caching modes send the statement they cached, and Postgres
				// refuses the numeric parameter for the boolean column itself.
				is.True(strings.Contains(werr.Error(), ErrorCodeDestinationNumericColumnType+": "))
			}
		})
	}
}

// TestRatArg_EveryTypeIsAcceptedOrRefused walks every type pgx knows, on the type
// map the destination builds, and asserts that a decimal has an encode plan for
// exactly the types of ratTypes. A codec that marshals any Go value (json, xml)
// and is not wrapped gives a plan for a decimal, stores garbage and acknowledges
// it: this test fails for it (#540).
func TestRatArg_EveryTypeIsAcceptedOrRefused(t *testing.T) {
	m := pgtype.NewMap()
	registerExactCodecs(m)
	registerRatCodecs(m)
	known := 0
	for oid := uint32(1); oid < 20000; oid++ {
		if _, ok := m.TypeForOID(oid); !ok {
			continue
		}
		known++
		_, accepted := ratTypes[oid]
		for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			plan := m.PlanEncode(oid, format, ratArg{})
			if accepted {
				if plan == nil && format == m.FormatCodeForOID(oid) {
					t.Errorf("type OID %d takes a decimal but has no plan", oid)
				}
				continue
			}
			if plan != nil {
				t.Errorf("type OID %d (format %d) has an encode plan for a decimal, but is not one of ratTypes: it would store %T garbage", oid, format, plan)
			}
		}
	}
	if known < 50 {
		t.Fatalf("only %d types found: the walk does not cover pgx's type map", known)
	}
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

// TestDestination_LearnDecimalDomains: only a domain over a type that takes a
// decimal is taught to the connection's type map, with the codec of its base
// type, and a domain over a type that takes none is not taught and stays
// refused. A domain over a type with a codec that marshals any value would
// otherwise be given that codec (#540).
func TestDestination_LearnDecimalDomains(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn, err := pgx.Connect(ctx, test.RegularConnString)
	is.NoErr(err)
	t.Cleanup(func() { _ = conn.Close(ctx) })
	registerExactCodecs(conn.TypeMap())
	registerRatCodecs(conn.TypeMap())

	id := strings.ToLower(test.RandomIdentifier(t))
	domains := map[string]string{id + "_dnum": "numeric(12,2)", id + "_dbool": "boolean", id + "_djsonb": "jsonb", id + "_dxml": "xml"}
	oids := map[string]uint32{}
	for name, base := range domains {
		_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE DOMAIN %q AS %s`, name, base))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP DOMAIN %q`, name)) })
		var oid uint32
		is.NoErr(conn.QueryRow(ctx, `SELECT $1::regtype::oid`, fmt.Sprintf("%q", name)).Scan(&oid))
		oids[name] = oid
	}

	learn := func(name string) (*Destination, bool) {
		table := strings.ToLower(test.RandomIdentifier(t))
		_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (id int PRIMARY KEY, amt %q)`, table, name))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE %q`, table)) })
		d := &Destination{conn: conn}
		p := &writePlan{}
		p.add(0, table, fmt.Sprintf(`INSERT INTO %q (amt) VALUES ($1)`, table),
			[]any{ratArg{column: "amt", r: big.NewRat(5, 2)}}, []string{"amt"})
		return d, d.learnDecimalDomains(ctx, p)
	}

	// A domain over numeric is taught, and then takes a decimal.
	d, learned := learn(id + "_dnum")
	is.True(learned)
	is.True(decimalTakesType(conn.TypeMap(), oids[id+"_dnum"]))
	is.Equal(len(d.learnedDomains), 1)

	// A domain over a type that takes none is not taught, and stays refused.
	for _, name := range []string{id + "_dbool", id + "_djsonb", id + "_dxml"} {
		d, learned := learn(name)
		is.True(!learned)
		is.Equal(len(d.learnedDomains), 0)
		_, registered := conn.TypeMap().TypeForOID(oids[name])
		is.True(!registered)
		is.True(!decimalTakesType(conn.TypeMap(), oids[name]))
	}
}
