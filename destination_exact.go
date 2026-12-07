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
	"errors"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"time"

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
