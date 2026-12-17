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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// MetadataKeyCheck is the record metadata key that binds MetadataOldKey to the
// record's new Key. Its value is the JSON of a KeyCheck: the text of every key
// column of the new key, as pgoutput sent it.
//
// The old key is only meaningful next to the key it was emitted with. A processor
// that transforms the key (a hash, a prefix, a cast, a time zone shift, a lookup)
// leaves the old key raw, and a delete of the raw value can hit an unrelated row.
// The destination therefore compares the record's current Key with this text in
// the database, through each column's own input function, before it deletes
// anything, and refuses the record when they differ
// (postgres.destination.old_key_mismatch). Postgres does the comparison because
// the Key a destination sees (a Go value after JSON, Avro or a processor) and
// the text of the new tuple have no common canonical form in Go; in the database
// both are values of the column's type, and equal means equal.
const MetadataKeyCheck = "postgres.key.check"

// KeyCheck is the decoded value of MetadataKeyCheck.
type KeyCheck struct {
	// New is the text of each key column of the new key.
	New map[string]string `json:"new"`
	// Types is the source type of each key column, as format_type writes it
	// ("timestamp with time zone", "numeric(10,2)", "integer"). The text of a
	// value is only the same value in a column of the same type: timestamptz text
	// loses its offset in a timestamp column, a timetz in a time column, and a
	// numeric(10,2) value rounds into numeric(10,0), so the destination refuses a
	// key change when its column's type is not the source's, or one of the exact
	// equivalences (SameKeyType).
	Types map[string]string `json:"types"`
}

// NewKeyCheck builds the check of a key from the text and the source type of
// its columns.
func NewKeyCheck(text, typeNames map[string]string) KeyCheck {
	return KeyCheck{New: maps.Clone(text), Types: maps.Clone(typeNames)}
}

// Encode returns the JSON of the check.
func (k KeyCheck) Encode() (string, error) {
	b, err := json.Marshal(k)
	return string(b), err
}

// ParseKeyCheck decodes the value of MetadataKeyCheck. A JSON null for a text or
// a type, a column without a type, and a check without columns are errors.
func ParseKeyCheck(s string) (KeyCheck, error) {
	var raw struct {
		New   map[string]*string `json:"new"`
		Types map[string]*string `json:"types"`
	}
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return KeyCheck{}, fmt.Errorf("not a key check: %w", err)
	}
	if len(raw.New) == 0 {
		return KeyCheck{}, errors.New("a key check names no columns")
	}
	k := KeyCheck{New: make(map[string]string, len(raw.New)), Types: make(map[string]string, len(raw.Types))}
	for c, v := range raw.New {
		t := raw.Types[c]
		if v == nil || t == nil || *t == "" {
			return KeyCheck{}, fmt.Errorf("the key column %q has no text or no type in the check", c)
		}
		k.New[c], k.Types[c] = *v, *t
	}
	if len(raw.Types) != len(raw.New) {
		return KeyCheck{}, errors.New("the check's types and columns differ")
	}
	return k, nil
}

// Columns returns the key columns, sorted.
func (k KeyCheck) Columns() []string {
	return slices.Sorted(maps.Keys(k.New))
}

// VerifyColumns reports why key does not have the columns of this check, or nil.
// The values are compared by the database (the destination's key check
// statement), not here.
func (k KeyCheck) VerifyColumns(key map[string]any) error {
	if len(key) != len(k.New) {
		return fmt.Errorf("the key has %d columns, the check %d", len(key), len(k.New))
	}
	for c := range k.New {
		if _, ok := key[c]; !ok {
			return fmt.Errorf("the key has no column %q", c)
		}
	}
	return nil
}

// SameKeyType reports whether a key value of the source type, written as text,
// means exactly the same value in a destination column of the other type, so that
// deleting by it removes the row it names and no other. Both are format_type
// names. The types are the same, or the pair is one of these, each exact:
//
//   - smallint to integer or bigint, and integer to bigint: a widening, every
//     value is the same number;
//   - character varying(n) (or character varying) to text: no padding and no
//     truncation, the string is the string.
//
// Everything else is not: timestamptz to timestamp drops the offset, timetz to
// time too, numeric(10,2) to numeric(10,0) rounds, bigint to integer overflows,
// text to character varying(n) can be cut, and character(n) pads.
func SameKeyType(source, destination string) bool {
	if source == destination {
		return true
	}
	switch destination {
	case typeInteger:
		return source == typeSmallint
	case typeBigint:
		return source == typeSmallint || source == typeInteger
	case typeText:
		return source == typeVarchar || strings.HasPrefix(source, typeVarchar+"(")
	}
	return false
}

// The format_type names SameKeyType compares.
const (
	typeSmallint = "smallint"
	typeInteger  = "integer"
	typeBigint   = "bigint"
	typeText     = "text"
	typeVarchar  = "character varying"
)
