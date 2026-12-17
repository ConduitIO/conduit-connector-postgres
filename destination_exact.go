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
	"math/big"
	"reflect"
	"regexp"
	"strconv"
	"time"

	"github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Exact values by column type (#435,
// docs/design-documents/20261206-destination-exact-values.md).
//
// floatArg checks a scalar float bound to a column. A float inside an array,
// and a time, reach pgx as they are, and only the column type decides whether
// pgx would change them: int2/int4/int8 truncate a float (also as array
// elements, which pgx encodes with the element type's codec), and
// timestamp/timestamptz/time truncate a time to the microsecond. A json, jsonb
// or text column keeps both exactly. registerExactCodecs replaces those six
// codecs on the connection with ones that check the value first.

// registerExactCodecs replaces the integer and time codecs of m with checking
// ones. Arrays of these types plan their elements through m by OID, so they
// are covered too. In exec and simple_protocol mode a time has no column type
// and pgx encodes it as timestamptz, so it is checked there whatever the
// column.
func registerExactCodecs(m *pgtype.Map) {
	for _, oid := range []uint32{pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID} {
		if t, ok := m.TypeForOID(oid); ok {
			m.RegisterType(&pgtype.Type{Name: t.Name, OID: t.OID, Codec: exactCodec{Codec: t.Codec, check: checkWholeFloat}})
		}
	}
	for _, oid := range []uint32{pgtype.TimestampOID, pgtype.TimestamptzOID, pgtype.TimeOID} {
		if t, ok := m.TypeForOID(oid); ok {
			m.RegisterType(&pgtype.Type{Name: t.Name, OID: t.OID, Codec: exactCodec{Codec: t.Codec, check: checkMicrosecondTime}})
		}
	}
}

// exactCodec is a codec that runs check on every value before encoding it with
// the wrapped codec. The check runs at Encode, not at PlanEncode: pgx memoizes
// a plan per Go type, so a plan must not depend on one value.
type exactCodec struct {
	pgtype.Codec
	check func(value any) error
}

func (c exactCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	inner := c.Codec.PlanEncode(m, oid, format, value)
	if inner == nil {
		return nil
	}
	return checkedPlan{inner: inner, check: c.check}
}

type checkedPlan struct {
	inner pgtype.EncodePlan
	check func(value any) error
}

func (p checkedPlan) Encode(value any, buf []byte) ([]byte, error) {
	// Invariant 6: a value is encoded only if the column stores it unchanged.
	// guard: destination-exact-codec-check tests=^TestExactCodecs$|^TestDestination_FloatArrayIntoIntegerArray$|^TestDestination_SubMicrosecondTime$
	if err := p.check(value); err != nil {
		return nil, err
	}
	return p.inner.Encode(value, buf)
}

// checkWholeFloat refuses a float (float64, float32, or pgx's wrapper of
// either, which is how a bare float reaches an integer codec) that is not a
// whole number in the int64 range. Every other value is the codec's business.
func checkWholeFloat(value any) error {
	v := reflect.ValueOf(value)
	if v.Kind() != reflect.Float64 && v.Kind() != reflect.Float32 {
		return nil
	}
	f := v.Float()
	if !(f >= -(1<<63) && f < 1<<63) || f != math.Trunc(f) {
		return &ValueNotRepresentableError{Reason: floatArg{f: f}.inexactReason()}
	}
	return nil
}

var timeType = reflect.TypeOf(time.Time{})

// checkMicrosecondTime refuses a time (time.Time, or pgx's wrapper of it)
// with a non-zero part below a microsecond: pgx truncates it, where
// Postgres's own input would round.
func checkMicrosecondTime(value any) error {
	v := reflect.ValueOf(value)
	if !v.IsValid() || v.Kind() != reflect.Struct || !v.Type().ConvertibleTo(timeType) {
		return nil
	}
	t, _ := v.Convert(timeType).Interface().(time.Time)
	if t.Nanosecond()%1000 != 0 {
		return &ValueNotRepresentableError{Reason: "a time with a fraction of a second below one microsecond cannot be " +
			"written to a timestamp, timestamptz or time column: they store at most microseconds, and the part below " +
			"would be truncated"}
	}
	return nil
}

// argIndex finds pgx's "failed to encode args[N]".
var argIndex = regexp.MustCompile(`failed to encode args\[(\d+)\]`)

// nameUnnamedColumn fills in the column of a ValueNotRepresentableError a
// codec raised (it cannot know the column) from the argument index in pgx's
// error. columns may be nil; then the error keeps "a statement argument".
func nameUnnamedColumn(err error, columns []string) {
	var vnr *ValueNotRepresentableError
	if !errors.As(err, &vnr) || vnr.Column != "" {
		return
	}
	m := argIndex.FindStringSubmatch(err.Error())
	if m == nil {
		return
	}
	if i, convErr := strconv.Atoi(m[1]); convErr == nil && i < len(columns) {
		vnr.Column = columns[i]
	}
}

// A decimal (*big.Rat) record value is bound by the type of the column it is
// written to (#540). It used to be sent as a decimal string, which Postgres
// converts for any column whose text input accepts it: 1 became true in a
// boolean column, 20261012 a date, 5/2 the bytes of "2.5" in a bytea. ratArg
// has no text or driver.Valuer form, so pgx finds an encode plan for it only
// where registerRatCodecs put one, and the other types, and a parameter whose
// type is not known, fail to encode. failWrite turns that failure into
// ErrorCodeDestinationNumericColumnType.

// ErrorCodeDestinationNumericColumnType prefixes the error for a decimal value
// written to a column whose type does not store a number as a number, or whose
// type cannot be resolved.
const ErrorCodeDestinationNumericColumnType = "postgres.destination.numeric_column_type"

// NumericColumnTypeError is the error for a decimal value whose target column
// is not one of the types registerRatCodecs accepts. It names the column and
// its type, never the value. The write fails, so nothing is acked (invariant 3).
type NumericColumnTypeError struct {
	// Column is the record field (and target column).
	Column string
	// Type is the column type as Postgres names it, empty if it could not be
	// resolved (the exec and simple_protocol query exec modes describe none).
	Type string
}

func (e *NumericColumnTypeError) Error() string {
	what := fmt.Sprintf("its type %q is not one that stores a decimal as a number", e.Type)
	if e.Type == "" {
		what = "its type could not be resolved (the query exec modes exec and simple_protocol do not describe " +
			"the statement's parameters)"
	}
	return fmt.Sprintf("%s: a decimal value cannot be written to column %q: %s. The record was not written. "+
		"Fix: change the column to numeric, an integer, real or double precision type (or text, varchar, char or oid "+
		"for a value that fits), or convert the field before the destination, for example with a processor; "+
		"use default_query_exec_mode=describe_exec (the default) so the column type is known",
		ErrorCodeDestinationNumericColumnType, e.Column, what)
}

// ratArg is a decimal record value bound to a statement parameter of the
// column named column.
type ratArg struct {
	column string
	r      *big.Rat
}

// ratKind is how a column type takes a decimal.
type ratKind int

const (
	ratNumeric ratKind = iota // exact decimal text, Postgres applies the column's scale
	ratInteger                // a whole number in the int64 range
	ratFloat64                // a float that holds the value unchanged
	ratFloat32                // the same, for a float4
	ratText                   // exact decimal text, never a truncated one
	ratOID                    // a whole number in the uint32 range
)

// ratTypes are the column types that take a decimal, and how. Every other
// type is refused. Decided in #540:
//
//   - numeric, int2, int4, int8: a number as a number (an integer column only
//     for a whole value, as #513 does for a float);
//   - float4, float8: only a value the float holds unchanged, so 0.1 goes in
//     and 1/3 or 16777217 into a real does not;
//   - text, varchar, bpchar: the exact decimal text, a lossless mapping that
//     people use for identifiers and codes; a value without an exact decimal
//     form (1/3) is refused rather than truncated; varchar(n) and char(n) still
//     refuse a value longer than n themselves;
//   - oid: a whole number, which is what an oid is;
//   - money is refused: its fraction digits depend on lc_monetary of the
//     server, so no client check can say that a value comes back unchanged.
var ratTypes = map[uint32]ratKind{
	pgtype.NumericOID: ratNumeric,
	pgtype.Int2OID:    ratInteger,
	pgtype.Int4OID:    ratInteger,
	pgtype.Int8OID:    ratInteger,
	pgtype.Float4OID:  ratFloat32,
	pgtype.Float8OID:  ratFloat64,
	pgtype.TextOID:    ratText,
	pgtype.VarcharOID: ratText,
	pgtype.BPCharOID:  ratText,
	pgtype.OIDOID:     ratOID,
}

// registerRatCodecs wraps the codec of every type of ratTypes so that it
// takes a ratArg. It runs after registerExactCodecs, which wraps some of the
// same codecs, so the wrappers nest.
//
// json, jsonb and xml encode any Go value (encoding/json, encoding/xml), which
// would store a ratArg as {} or <ratArg></ratArg>; they are wrapped to take
// none. TestRatArg_EveryTypeIsAcceptedOrRefused walks every type pgx knows, so
// a codec of this kind that is not listed here fails the build.
func registerRatCodecs(m *pgtype.Map) {
	for _, oid := range []uint32{pgtype.JSONOID, pgtype.JSONBOID, pgtype.XMLOID} {
		if t, ok := m.TypeForOID(oid); ok {
			m.RegisterType(&pgtype.Type{Name: t.Name, OID: t.OID, Codec: noRatCodec{Codec: t.Codec}})
		}
	}
	for oid, kind := range ratTypes {
		if t, ok := m.TypeForOID(oid); ok {
			m.RegisterType(&pgtype.Type{Name: t.Name, OID: t.OID, Codec: ratCodec{Codec: t.Codec, kind: kind}})
		}
	}
}

// ratCodec is a codec that also encodes a ratArg, as the type kind says.
type ratCodec struct {
	pgtype.Codec
	kind ratKind
}

func (c ratCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	if _, ok := value.(ratArg); !ok {
		return c.Codec.PlanEncode(m, oid, format, value)
	}
	inner := c.Codec.PlanEncode(m, oid, format, c.sample())
	if inner == nil {
		return nil
	}
	return ratPlan{inner: inner, kind: c.kind}
}

// sample is a value of the type the wrapped codec encodes a ratArg as.
func (c ratCodec) sample() any {
	switch c.kind {
	case ratNumeric:
		return pgtype.Numeric{}
	case ratInteger:
		return pgtype.Int8{}
	case ratFloat64, ratFloat32:
		return pgtype.Float8{}
	case ratOID:
		return pgtype.Uint32{}
	default:
		return ""
	}
}

type ratPlan struct {
	inner pgtype.EncodePlan
	kind  ratKind
}

func (p ratPlan) Encode(value any, buf []byte) ([]byte, error) {
	a, ok := value.(ratArg)
	if !ok {
		return nil, fmt.Errorf("ratPlan: unexpected %T", value)
	}
	// Invariant 6: a decimal is written to a column only if the column stores
	// it unchanged (or, for numeric, applies its own declared scale).
	// guard: destination-decimal-exact-by-type tests=^TestDestination_DecimalByColumnType$|^TestRatArg_Holds$
	if !a.holds(p.kind) {
		return nil, a.refuse(a.reason(p.kind))
	}
	v, err := a.value(p.kind)
	if err != nil {
		return nil, err
	}
	return p.inner.Encode(v, buf)
}

// reason says why a decimal that kind's type cannot hold is refused, without
// the value.
func (a ratArg) reason(kind ratKind) string {
	switch kind {
	case ratInteger:
		return "a decimal that is not a whole number in the int64 range cannot be written to an integer column"
	case ratOID:
		return "a decimal that is not a whole number in the uint32 range cannot be written to an oid column"
	case ratFloat64, ratFloat32:
		return "a decimal that the float column type cannot hold unchanged cannot be written to it"
	case ratText:
		return "a decimal without an exact decimal text cannot be written to a text column (it would be truncated)"
	default:
		return "the decimal is not a number Postgres accepts"
	}
}

// holds reports whether a column of kind's type stores the decimal unchanged
// (numeric: up to its own declared scale).
func (a ratArg) holds(kind ratKind) bool {
	if a.r == nil {
		return false
	}
	switch kind {
	case ratInteger:
		return a.r.IsInt() && a.r.Num().IsInt64()
	case ratOID:
		return a.r.IsInt() && a.r.Num().IsUint64() && a.r.Num().Uint64() <= math.MaxUint32
	case ratFloat64:
		_, ok := floatHolding(a.r, 64)
		return ok
	case ratFloat32:
		_, ok := floatHolding(a.r, 32)
		return ok
	case ratText:
		_, ok := internal.ExactDecimalString(a.r)
		return ok
	default:
		return true
	}
}

// value returns the decimal in the form the column type's codec takes. It
// assumes holds(kind): it does not check.
func (a ratArg) value(kind ratKind) (any, error) {
	switch kind {
	case ratInteger:
		return pgtype.Int8{Int64: a.r.Num().Int64(), Valid: true}, nil
	case ratOID:
		return pgtype.Uint32{Uint32: uint32(a.r.Num().Uint64()), Valid: true}, nil //nolint:gosec // holds checked the range
	case ratFloat64:
		f, _ := floatHolding(a.r, 64)
		return pgtype.Float8{Float64: f, Valid: true}, nil
	case ratFloat32:
		f, _ := floatHolding(a.r, 32)
		return pgtype.Float8{Float64: f, Valid: true}, nil
	case ratText:
		s, _ := internal.ExactDecimalString(a.r)
		return s, nil
	default:
		var n pgtype.Numeric
		if err := n.Scan(internal.RatToDecimalString(a.r)); err != nil {
			return nil, a.refuse(a.reason(kind))
		}
		return n, nil
	}
}

func (a ratArg) refuse(reason string) error {
	return &ValueNotRepresentableError{Column: a.column, Reason: reason}
}

// floatHolding returns the float of the given width (32 or 64) that holds r
// unchanged: the one whose shortest decimal text, the text Postgres prints for
// it, is r. 0.1 holds (its float prints as 0.1); 1/3 never does, and neither
// does 16777217 in a float4.
func floatHolding(r *big.Rat, bits int) (float64, bool) {
	f, _ := r.Float64()
	if bits == 32 {
		f = float64(float32(f))
	}
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	back, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, bits))
	if !ok || back.Cmp(r) != 0 {
		return 0, false
	}
	return f, true
}

// decimalTakesType reports whether pgx has a way to encode a decimal for a
// parameter of type oid, in either format.
func decimalTakesType(m *pgtype.Map, oid uint32) bool {
	a := ratArg{}
	return m.PlanEncode(oid, pgtype.BinaryFormatCode, a) != nil || m.PlanEncode(oid, pgtype.TextFormatCode, a) != nil
}

// refusedDecimal returns a NumericColumnTypeError for the first decimal among
// args whose parameter type (from the described statement sd) takes none, or
// nil. It resolves the type's name with the server, so it runs only on the
// error path.
func (d *Destination) refusedDecimal(ctx context.Context, sd *pgconn.StatementDescription, args []any) error {
	for i, a := range args {
		ra, ok := a.(ratArg)
		if !ok || i >= len(sd.ParamOIDs) {
			continue
		}
		oid := sd.ParamOIDs[i]
		if decimalTakesType(d.conn.TypeMap(), oid) {
			continue
		}
		name := ""
		if err := d.conn.QueryRow(ctx, `SELECT pg_catalog.format_type($1::oid, NULL)`, oid).Scan(&name); err != nil || name == "" {
			name = fmt.Sprintf("with OID %d", oid)
		}
		return &NumericColumnTypeError{Column: ra.column, Type: name}
	}
	return nil
}

// noRatCodec is a codec that does not encode a ratArg, whatever the wrapped
// codec would do with it.
type noRatCodec struct{ pgtype.Codec }

func (c noRatCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	if _, ok := value.(ratArg); ok {
		return nil
	}
	return c.Codec.PlanEncode(m, oid, format, value)
}

// columnDecimal says how one column takes a decimal: the kind of the column's
// type (through its domains), whether that type takes one at all, and the
// type's name for the error.
type columnDecimal struct {
	kind     ratKind
	ok       bool
	typeName string
}

// domainDecimal is a domain over a type that takes a decimal.
type domainDecimal struct {
	name string
	base uint32
}

// text is the decimal as the text Postgres parses for a column of kind, for the
// query exec modes that describe no parameter types. It assumes holds(kind).
func (a ratArg) text(kind ratKind) string {
	if kind == ratNumeric {
		return internal.RatToDecimalString(a.r)
	}
	s, _ := internal.ExactDecimalString(a.r)
	return s
}

// bindDecimals returns w's arguments with each decimal replaced by its text,
// after checking it against the type of the column it is written to, read from
// the catalog (learnDecimalKinds). This is the exec and simple_protocol
// counterpart of the codecs of registerRatCodecs, which need the parameter's
// type, and those modes send none. A column whose type does not take a decimal,
// and one whose type cannot be resolved, refuse the write.
//
// Invariant 6: the same rule as ratPlan.Encode, so the two modes cannot differ.
func (d *Destination) bindDecimals(ctx context.Context, w plannedWrite) ([]any, error) {
	args := w.args
	copied := false
	for i, a := range w.args {
		ra, ok := a.(ratArg)
		if !ok {
			continue
		}
		text, err := d.bindDecimal(ctx, w.table, ra, false)
		if err != nil {
			return nil, err
		}
		if !copied {
			args = append([]any(nil), w.args...)
			copied = true
		}
		args[i] = text
	}
	return args, nil
}

// bindDecimal checks one decimal against its column's type and returns its
// text. A refusal that rests on column types learned earlier is checked again
// against the catalog before it is final: the table may have been altered
// since (an ADD COLUMN or a new type), and the schema guard only runs once the
// batch is sent.
func (d *Destination) bindDecimal(ctx context.Context, table string, ra ratArg, fresh bool) (string, error) {
	kinds, err := d.decimalKindsOf(ctx, table)
	if err != nil {
		return "", err
	}
	col, found := kinds[ra.column]
	var refusal error
	switch {
	case !found:
		refusal = &NumericColumnTypeError{Column: ra.column}
	case !col.ok:
		refusal = &NumericColumnTypeError{Column: ra.column, Type: col.typeName}
	case !ra.holds(col.kind):
		refusal = ra.refuse(ra.reason(col.kind))
	}
	// guard: destination-decimal-exec-refused tests=^TestDestination_DecimalExecMode$|^TestDestination_DecimalByColumnType$
	if refusal != nil {
		if !fresh {
			delete(d.decimalKinds, table)
			return d.bindDecimal(ctx, table, ra, true)
		}
		return "", refusal
	}
	return ra.text(col.kind), nil
}

// decimalKindsOf returns table's column kinds, reading them once per schema
// fingerprint (forgetSchema drops them with it).
func (d *Destination) decimalKindsOf(ctx context.Context, table string) (map[string]columnDecimal, error) {
	if k, ok := d.decimalKinds[table]; ok {
		return k, nil
	}
	k, err := d.learnDecimalKinds(ctx, table)
	if err != nil {
		return nil, err
	}
	if d.decimalKinds == nil {
		d.decimalKinds = make(map[string]map[string]columnDecimal)
	}
	d.decimalKinds[table] = k
	return k, nil
}

// decimalColumnsSQL reads the column types of the table named by $1 (a quoted
// identifier, resolved through search_path as the write's table reference is).
const decimalColumnsSQL = `
SELECT a.attname::text, a.atttypid::oid, pg_catalog.format_type(a.atttypid, NULL), t.typtype::text, t.typbasetype::oid
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
WHERE a.attrelid = pg_catalog.to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped`

func (d *Destination) learnDecimalKinds(ctx context.Context, table string) (map[string]columnDecimal, error) {
	rows, err := d.conn.Query(ctx, decimalColumnsSQL, quoteIdent(table))
	if err != nil {
		return nil, fmt.Errorf("failed to read the column types of table %q: %w", table, err)
	}
	defer rows.Close()
	type col struct {
		name, typeName, typtype string
		oid, base               uint32
	}
	var cols []col
	for rows.Next() {
		var c col
		if err := rows.Scan(&c.name, &c.oid, &c.typeName, &c.typtype, &c.base); err != nil {
			return nil, fmt.Errorf("failed to read the column types of table %q: %w", table, err)
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the column types of table %q: %w", table, err)
	}
	rows.Close()
	out := make(map[string]columnDecimal, len(cols))
	for _, c := range cols {
		base := c.oid
		if c.typtype == "d" {
			if base, err = d.domainBase(ctx, c.oid); err != nil {
				return nil, err
			}
		}
		kind, ok := ratTypes[base]
		out[c.name] = columnDecimal{kind: kind, ok: ok && base != 0, typeName: c.typeName}
	}
	return out, nil
}

// domainBase follows a domain's base types to the first type that is not a
// domain. It returns 0 if the chain cannot be followed.
func (d *Destination) domainBase(ctx context.Context, oid uint32) (uint32, error) {
	for depth := 0; depth < 16; depth++ {
		var typtype string
		var base uint32
		if err := d.conn.QueryRow(ctx, `SELECT typtype::text, typbasetype::oid FROM pg_catalog.pg_type WHERE oid = $1::oid`, oid).
			Scan(&typtype, &base); err != nil {
			return 0, fmt.Errorf("failed to resolve the type with OID %d: %w", oid, err)
		}
		if typtype != "d" {
			return oid, nil
		}
		oid = base
	}
	return 0, nil
}

// registerLearnedDomains teaches the current connection's type map the domains
// this destination learned, with the codec of their base type, so a decimal
// is bound for a domain as it is for the type under it.
func (d *Destination) registerLearnedDomains() {
	m := d.conn.TypeMap()
	for oid, dom := range d.learnedDomains {
		if base, ok := m.TypeForOID(dom.base); ok {
			m.RegisterType(&pgtype.Type{Name: dom.name, OID: oid, Codec: base.Codec})
		}
	}
}

// learnDecimalDomains finds, among the parameters of p's statements that take a
// decimal and have no plan for it, the domains over a type that does take one,
// and registers them. It reports whether it learned any, in which case the
// write can be tried again. It runs only after a write failed to encode.
func (d *Destination) learnDecimalDomains(ctx context.Context, p *writePlan) bool {
	if d.conn == nil || d.conn.IsClosed() {
		return false
	}
	learned := false
	_ = d.withConn(ctx, func(ctx context.Context) error {
		seen := map[string]*pgconn.StatementDescription{}
		for _, w := range p.writes {
			sd, ok := seen[w.sql]
			if !ok {
				var err error
				if sd, err = d.conn.PgConn().Prepare(ctx, "", w.sql, nil); err != nil {
					continue
				}
				seen[w.sql] = sd
			}
			for i, a := range w.args {
				if _, isDec := a.(ratArg); !isDec || i >= len(sd.ParamOIDs) || decimalTakesType(d.conn.TypeMap(), sd.ParamOIDs[i]) {
					continue
				}
				oid := sd.ParamOIDs[i]
				base, err := d.domainBase(ctx, oid)
				if err != nil || base == 0 || base == oid {
					continue
				}
				// Only a domain over a type that takes a decimal is taught: another base
				// is not given a place in the type map, and a codec of it that took any
				// Go value would not be given a domain's OID.
				// guard: destination-decimal-domain-base-checked tests=^TestDestination_LearnDecimalDomains$
				if _, takes := ratTypes[base]; !takes {
					continue
				}
				var name string
				if err := d.conn.QueryRow(ctx, `SELECT typname::text FROM pg_catalog.pg_type WHERE oid = $1::oid`, oid).Scan(&name); err != nil {
					continue
				}
				if d.learnedDomains == nil {
					d.learnedDomains = make(map[uint32]domainDecimal)
				}
				d.learnedDomains[oid] = domainDecimal{name: name, base: base}
				learned = true
			}
		}
		return nil
	})
	if learned {
		d.registerLearnedDomains()
	}
	return learned
}
