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
}

// NewKeyCheck builds the check of a key from the text of its columns.
func NewKeyCheck(text map[string]string) KeyCheck {
	return KeyCheck{New: maps.Clone(text)}
}

// Encode returns the JSON of the check.
func (k KeyCheck) Encode() (string, error) {
	b, err := json.Marshal(k)
	return string(b), err
}

// ParseKeyCheck decodes the value of MetadataKeyCheck.
func ParseKeyCheck(s string) (KeyCheck, error) {
	var k KeyCheck
	if err := json.Unmarshal([]byte(s), &k); err != nil {
		return KeyCheck{}, fmt.Errorf("not a key check: %w", err)
	}
	if len(k.New) == 0 {
		return KeyCheck{}, errors.New("a key check names no columns")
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
