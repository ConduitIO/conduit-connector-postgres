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
	kc := NewKeyCheck(map[string]string{"b": "x", "a": "5"})
	enc, err := kc.Encode()
	is.NoErr(err)
	got, err := ParseKeyCheck(enc)
	is.NoErr(err)
	is.Equal(got.Columns(), []string{"a", "b"})

	is.NoErr(got.VerifyColumns(map[string]any{"a": int32(5), "b": "x"}))
	is.True(got.VerifyColumns(map[string]any{"a": 5, "uts": "x"}) != nil)       // a column renamed
	is.True(got.VerifyColumns(map[string]any{"a": 5, "b": "x", "c": 1}) != nil) // a column added
	is.True(got.VerifyColumns(map[string]any{"a": 5}) != nil)                   // a column dropped

	_, err = ParseKeyCheck("")
	is.True(err != nil)
	_, err = ParseKeyCheck(`{"new":{}}`)
	is.True(err != nil)
}
