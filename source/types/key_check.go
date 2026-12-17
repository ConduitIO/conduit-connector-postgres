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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
)

// MetadataKeyCheck is the record metadata key that binds MetadataOldKey to the
// record's new Key. Its value is the JSON of a KeyCheck: the key columns, the
// columns whose value the digest covers, and a digest of those values as the
// source saw them in the new tuple.
//
// The old key says which row the update replaces; it is only meaningful next
// to the key it was emitted with. A processor that transforms the key (a hash, a
// prefix, a cast) leaves the old key raw, and a delete of the raw value can hit
// an unrelated row. The destination therefore honours the old key only when
// the record's current Key still matches the check, and refuses the record
// otherwise (postgres.destination.old_key_mismatch): applying the update alone
// would leave the row under its old key, the bug the field exists to fix.
const MetadataKeyCheck = "postgres.key.check"

// KeyCheck is the decoded value of MetadataKeyCheck.
type KeyCheck struct {
	// Cols are the key columns, sorted.
	Cols []string `json:"cols"`
	// With are the key columns whose value the digest covers, sorted: the
	// integer and text columns, whose value is the same string in a JSON or an
	// Avro record and after a processor that left it alone. The other columns are
	// covered by name only.
	With []string `json:"with"`
	// Sum is the hex SHA-256 of the covered values (keySum).
	Sum string `json:"sum"`
}

// NewKeyCheck builds the check of a key: cols are its columns, with the ones
// to cover, values the text of each covered column.
func NewKeyCheck(cols, with []string, values map[string]string) KeyCheck {
	c := KeyCheck{Cols: slices.Sorted(slices.Values(cols)), With: slices.Sorted(slices.Values(with))}
	c.Sum = keySum(c.With, func(col string) string { return values[col] })
	return c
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
	if len(k.Cols) == 0 || k.Sum == "" {
		return KeyCheck{}, errors.New("a key check names no columns or no digest")
	}
	return k, nil
}

func keySum(with []string, text func(string) string) string {
	h := sha256.New()
	for _, c := range with {
		t := text(c)
		fmt.Fprintf(h, "%d:%s=%d:%s;", len(c), c, len(t), t)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Verify reports why key is not the key this check was made for, or nil when it
// is: the same columns, and the same value in every covered column. A covered
// column whose value is no longer an integer or a string (a processor changed
// its type) does not match.
func (k KeyCheck) Verify(key map[string]any) error {
	if len(key) != len(k.Cols) {
		return fmt.Errorf("the key has %d columns, the check %d", len(key), len(k.Cols))
	}
	for _, c := range k.Cols {
		if _, ok := key[c]; !ok {
			return fmt.Errorf("the key has no column %q", c)
		}
	}
	text := make(map[string]string, len(k.With))
	for _, c := range k.With {
		t, ok := canonText(key[c])
		if !ok {
			return fmt.Errorf("the value of the key column %q is not an integer or a string", c)
		}
		text[c] = t
	}
	if keySum(k.With, func(c string) string { return text[c] }) != k.Sum {
		return errors.New("the key's values are not the ones the old key was emitted with")
	}
	return nil
}

// canonText is the text of an integer or a string key value as it is in the new
// tuple: the decimal of an integer (a JSON number that is a whole number below
// 2^53 is one), the string itself.
func canonText(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case int:
		return strconv.FormatInt(int64(t), 10), true
	case int8:
		return strconv.FormatInt(int64(t), 10), true
	case int16:
		return strconv.FormatInt(int64(t), 10), true
	case int32:
		return strconv.FormatInt(int64(t), 10), true
	case int64:
		return strconv.FormatInt(t, 10), true
	case uint:
		return strconv.FormatUint(uint64(t), 10), true
	case uint8:
		return strconv.FormatUint(uint64(t), 10), true
	case uint16:
		return strconv.FormatUint(uint64(t), 10), true
	case uint32:
		return strconv.FormatUint(uint64(t), 10), true
	case uint64:
		return strconv.FormatUint(t, 10), true
	case float64:
		if t != math.Trunc(t) || math.Abs(t) >= 1<<53 {
			return "", false
		}
		return strconv.FormatInt(int64(t), 10), true
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return "", false
		}
		return strconv.FormatInt(n, 10), true
	}
	return "", false
}
