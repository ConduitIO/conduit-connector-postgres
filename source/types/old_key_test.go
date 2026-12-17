// Copyright © 2022 Meroxa, Inc.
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

package types

import (
	"testing"

	"github.com/matryer/is"
)

func TestParseOldKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		want    map[string]string
		wantErr bool
	}{
		{name: "one column", in: `{"id":"3"}`, want: map[string]string{"id": "3"}},
		{name: "composite, text kept as sent", in: `{"a":"-9223372036854775808","b":"x y","c":"\\x01"}`, want: map[string]string{"a": "-9223372036854775808", "b": "x y", "c": "\\x01"}},
		{name: "empty", in: "", wantErr: true},
		{name: "not json", in: "id=3", wantErr: true},
		{name: "no columns", in: "{}", wantErr: true},
		{name: "a number", in: `{"id":3}`, wantErr: true},
		{name: "null", in: `{"id":null}`, wantErr: true},
		{name: "an array", in: `{"id":["3"]}`, wantErr: true},
		{name: "trailing data", in: `{"id":"3"} x`, wantErr: true},
		{name: "not an object", in: `["3"]`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			got, err := ParseOldKey(tc.in)
			if tc.wantErr {
				is.True(err != nil)
				return
			}
			is.NoErr(err)
			is.Equal(got, tc.want)
		})
	}
}

func TestKeyCheck(t *testing.T) {
	is := is.New(t)
	kc := NewKeyCheck(map[string]string{"b": "x", "a": "5"}, map[string]string{"b": "text", "a": "integer"}, map[string]string{"b": "text", "a": "integer"})
	enc, err := kc.Encode()
	is.NoErr(err)
	got, err := ParseKeyCheck(enc)
	is.NoErr(err)
	is.Equal(got.Columns(), []string{"a", "b"})
	is.Equal(got.Types["a"], "integer")
	is.Equal(got.Bases["b"], "text")

	is.NoErr(got.VerifyColumns(map[string]any{"a": int32(5), "b": "x"}))
	is.True(got.VerifyColumns(map[string]any{"a": 5, "uts": "x"}) != nil)       // a column renamed
	is.True(got.VerifyColumns(map[string]any{"a": 5, "b": "x", "c": 1}) != nil) // a column added
	is.True(got.VerifyColumns(map[string]any{"a": 5}) != nil)                   // a column dropped

	for _, bad := range []string{
		"", "null", `{"new":{}}`, `{"new":{"a":"1"}}`, // no types
		`{"new":{"a":null},"types":{"a":"integer"}}`,           // a null text
		`{"new":{"a":"1"},"types":{"a":null}}`,                 // a null type
		`{"new":{"a":"1"},"types":{"a":""}}`,                   // an empty type
		`{"new":{"a":"1"},"types":{"a":"integer","b":"text"}}`, // a type for a column that is not there
	} {
		_, err := ParseKeyCheck(bad)
		is.True(err != nil)
	}
}

func TestAllowedKeyTypes(t *testing.T) {
	is := is.New(t)
	is.Equal(AllowedKeyTypes("smallint"), []string{"smallint", "integer", "bigint"})
	is.Equal(AllowedKeyTypes("integer"), []string{"integer", "bigint"})
	is.Equal(AllowedKeyTypes("character varying(10)"), []string{"character varying(10)", "text"})
	is.Equal(AllowedKeyTypes("timestamp with time zone"), []string{"timestamp with time zone"})
	is.Equal(AllowedKeyTypes("mydomain"), []string{"mydomain"}) // a domain is itself; its base is compared separately
}

func TestSameKeyType(t *testing.T) {
	for _, tc := range []struct {
		source, destination string
		same                bool
	}{
		{"integer", "integer", true},
		{"timestamp with time zone", "timestamp with time zone", true},
		{"numeric(10,2)", "numeric(10,2)", true},
		{"smallint", "integer", true},
		{"smallint", "bigint", true},
		{"integer", "bigint", true},
		{"character varying(10)", "text", true},
		{"character varying", "text", true},
		{"timestamp with time zone", "timestamp without time zone", false},
		{"time with time zone", "time without time zone", false},
		{"numeric(10,2)", "numeric(10,0)", false},
		{"numeric(10,0)", "numeric(10,2)", false},
		{"bigint", "integer", false},
		{"integer", "smallint", false},
		{"text", "character varying(5)", false},
		{"text", "character varying", false},
		{"character(3)", "text", false},
		{"text", "character(3)", false},
		{"integer", "numeric", false},
		{"date", "timestamp without time zone", false},
	} {
		t.Run(tc.source+" to "+tc.destination, func(t *testing.T) {
			is.New(t).Equal(SameKeyType(tc.source, tc.destination), tc.same)
		})
	}
}
