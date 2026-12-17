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
	kc := NewKeyCheck([]string{"b", "a", "ts"}, []string{"b", "a"}, map[string]string{"a": "5", "b": "x"})
	enc, err := kc.Encode()
	is.NoErr(err)
	got, err := ParseKeyCheck(enc)
	is.NoErr(err)

	for _, tc := range []struct {
		name string
		key  map[string]any
		ok   bool
	}{
		{"the key it was made for, as Avro has it", map[string]any{"a": int32(5), "b": "x", "ts": "anything"}, true},
		{"as JSON has it", map[string]any{"a": float64(5), "b": "x", "ts": 12.5}, true},
		{"a covered value changed", map[string]any{"a": int64(6), "b": "x", "ts": "t"}, false},
		{"a covered value became text", map[string]any{"a": "5", "b": "x", "ts": "t"}, true}, // the same text
		{"a covered value became a float", map[string]any{"a": 5.5, "b": "x", "ts": "t"}, false},
		{"a covered value became bytes", map[string]any{"a": []byte("5"), "b": "x", "ts": "t"}, false},
		{"a column renamed", map[string]any{"a": 5, "b": "x", "uts": "t"}, false},
		{"a column added", map[string]any{"a": 5, "b": "x", "ts": "t", "c": 1}, false},
		{"a column dropped", map[string]any{"a": 5, "b": "x"}, false},
		{"a whole number beyond 2^53 is not exact", map[string]any{"a": float64(1 << 60), "b": "x", "ts": "t"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			err := got.Verify(tc.key)
			is.Equal(err == nil, tc.ok)
		})
	}

	_, err = ParseKeyCheck("")
	is.True(err != nil)
	_, err = ParseKeyCheck(`{"cols":[],"with":[],"sum":""}`)
	is.True(err != nil)
}
