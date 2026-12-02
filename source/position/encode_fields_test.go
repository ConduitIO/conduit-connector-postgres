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

package position

import (
	"reflect"
	"testing"
)

// fillNonZero sets every field reachable from v (struct fields, one map
// entry, one slice element, pointer targets) to a non-zero plain value, by
// reflection, so a field added to Position, SnapshotPosition or
// SchemaVersion is set here without anyone editing this test.
func fillNonZero(t *testing.T, v reflect.Value, path string) {
	t.Helper()
	switch v.Kind() {
	case reflect.String:
		v.SetString("x")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fillNonZero(t, v.Elem(), path+"*")
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fillNonZero(t, v.Index(0), path+"[0]")
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k := reflect.New(v.Type().Key()).Elem()
		fillNonZero(t, k, path+"<key>")
		e := reflect.New(v.Type().Elem()).Elem()
		fillNonZero(t, e, path+"<elem>")
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fillNonZero(t, v.Field(i), path+"."+v.Type().Field(i).Name)
			}
		}
	default:
		t.Fatalf("%s: kind %s has no filler; teach fillNonZero and the encoder about it", path, v.Kind())
	}
}

// TestPosition_EncodeCoversEveryField is what keeps the encoder in step with
// the fields of Position, SnapshotPosition and SchemaVersion. The generators in
// this package list fields by hand, and every field but a few is omitempty, so
// a field added to a struct stays zero in them, json.Marshal leaves it out and
// so does the encoder: the suite would stay green while production dropped the
// field from every position (invariant 2). Here every exported field is set by
// reflection. Every field of Position, set, takes the direct path and equals json.Marshal:
// a field the encoder does not write fails here, not in production.
func TestPosition_EncodeCoversEveryField(t *testing.T) {
	var p Position
	fillNonZero(t, reflect.ValueOf(&p).Elem(), "Position")
	if _, ok := appendPosition(nil, p); !ok {
		t.Fatal("a fully set plain position did not take the direct path")
	}
	checkEncoding(t, p)
}
