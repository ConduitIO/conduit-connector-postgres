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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// MetadataOldKey is the record metadata key of an UPDATE that changed a
// primary key column: its value is the JSON object of the key columns to the
// text of their values before the update, as Postgres sent it, for example
// {"id":"3"} or {"a":"1","b":"x"} (docs/design-documents/20261216-composite-primary-keys.md,
// section 8). The record's Key is the new key. The Postgres destination deletes
// the row under the old key and upserts the new one in one transaction (#386); a
// destination that does not know the key can ignore it.
//
// It is metadata, not Payload.Before: Before is the old row, which the source
// sends only under REPLICA IDENTITY FULL and which under Avro is encoded against
// the payload schema; a key-only Before would be a row of NULLs. The metadata is
// copied with the record by processors and by the dead-letter queue, and carries
// no schema. Values are text, not typed JSON, so that the destination can bind
// them as text parameters and Postgres parses them with the column's own input
// function: exact for every type the source carries (integers, numeric, text,
// uuid, bool, bytea, floats). The source stops with
// postgres.source.key_change_unsupported for a key of another type.
const MetadataOldKey = "postgres.key.old"

// ParseOldKey decodes the value of MetadataOldKey: a non-empty JSON object of
// column name to string.
func ParseOldKey(s string) (map[string]string, error) {
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("not a JSON object: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON object")
	}
	if len(raw) == 0 {
		return nil, errors.New("no key columns")
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		str, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("column %q holds a %T, not the text of its value", k, v)
		}
		out[k] = str
	}
	return out, nil
}
