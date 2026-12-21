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
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"sync"
)

// This file is ToSDKPosition's encoder. encoding/json's reflection walk cost
// 14 to 20 s of an 81 s Kafka parity profile: every CDC record builds a
// position. The encoder writes the same bytes, field for field, as
// json.Marshal(p.Stamped()), which is the contract: a position is a
// serialized format (invariant 2), the engine compares and stores positions
// as bytes, and a rewrite that reordered or reformatted anything would look
// like a new position.
//
// It does not reimplement encoding/json's string escaping. It writes a string
// only when that string is plain: printable ASCII with no '"', '\', '<', '>'
// or '&', where json.Marshal's output is the string between two quotes.
// Every other string (a table name with a quote, an angle bracket, a control
// character, non-ASCII text or invalid UTF-8) makes the whole position go to
// json.Marshal. Such names are rare, and the fallback costs only the
// speed-up. Digits and the characters of an LSN, a slot identity, a hash and
// "namespace.table" are all plain.

// bufPool holds encode buffers, so a position costs the one allocation of
// its result. A buffer that grew past maxPooledBuf (a very large schema
// history) is not kept.
var bufPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 2048)
	return &b
}}

const maxPooledBuf = 1 << 16

// marshalStamped is ToSDKPosition's body for an already stamped position:
// json.Marshal's bytes, from the direct encoder when every string is plain.
func marshalStamped(p Position) []byte {
	bp := bufPool.Get().(*[]byte) //nolint:forcetypeassert // the pool only holds *[]byte
	b, ok := appendPosition((*bp)[:0], p)
	// Invariant 2: the bytes are json.Marshal's or json.Marshal is run. A
	// position holding a string the encoder does not write (a quote in a
	// table name, say) must not be written with that string unescaped.
	// guard: position-encode-falls-back-on-escapable-strings tests=^(TestPosition_Encode|FuzzPositionEncode)
	if !ok {
		putBuf(bp, b)
		return marshalReference(p)
	}
	out := bytes.Clone(b)
	putBuf(bp, b)
	return out
}

// putBuf returns the encode buffer to the pool unless it grew past
// maxPooledBuf, on the fallback path as on the direct one.
func putBuf(bp *[]byte, b []byte) {
	if cap(b) <= maxPooledBuf {
		*bp = b[:0]
		bufPool.Put(bp)
	}
}

// marshalReference is the encoding/json encoding the direct encoder has to
// equal.
func marshalReference(p Position) []byte {
	v, err := json.Marshal(p)
	if err != nil {
		// This should never happen, all Position structs should be valid.
		panic(err)
	}
	return v
}

// appendPosition appends p as encoding/json would write it, fields in
// declaration order, omitempty fields omitted. ok is false when a string in p
// is not plain; b is then partial and must be discarded.
func appendPosition(b []byte, p Position) (_ []byte, ok bool) {
	b = append(b, '{')
	if p.Version != 0 {
		b = append(b, `"version":`...)
		b = strconv.AppendInt(b, int64(p.Version), 10)
		b = append(b, ',')
	}
	b = append(b, `"type":`...)
	b = strconv.AppendInt(b, int64(p.Type), 10)

	if b, ok = appendSnapshots(b, p.Snapshots); !ok {
		return b, false
	}

	if b, ok = appendStringField(b, "last_lsn", p.LastLSN); !ok {
		return b, false
	}
	if b, ok = appendStringField(b, "snapshot_low_watermark_lsn", p.SnapshotLowWatermarkLSN); !ok {
		return b, false
	}

	if b, ok = appendSchemaHistory(b, p.SchemaHistory); !ok {
		return b, false
	}

	if b, ok = appendStringField(b, "tx_commit_lsn", p.TxCommitLSN); !ok {
		return b, false
	}
	if p.TxSeq != 0 {
		b = append(b, `,"tx_seq":`...)
		b = strconv.AppendUint(b, p.TxSeq, 10)
	}
	if b, ok = appendStringField(b, "schema_drift_marker", p.SchemaDriftMarker); !ok {
		return b, false
	}
	if b, ok = appendStringField(b, "slot_identity", p.SlotIdentity); !ok {
		return b, false
	}
	if b, ok = appendStringField(b, "system_identifier", p.SystemIdentifier); !ok {
		return b, false
	}
	if p.Timeline != 0 {
		b = append(b, `,"timeline":`...)
		b = strconv.AppendInt(b, int64(p.Timeline), 10)
	}
	if p.TxXid != 0 {
		b = append(b, `,"tx_xid":`...)
		b = strconv.AppendUint(b, uint64(p.TxXid), 10)
	}
	if p.TxCommitTime != 0 {
		b = append(b, `,"tx_commit_time":`...)
		b = strconv.AppendInt(b, p.TxCommitTime, 10)
	}
	if p.LowKeyGapChecked {
		b = append(b, `,"low_key_gap_checked":true`...)
	}
	if b, ok = appendKeyColumns(b, p.KeyColumns); !ok {
		return b, false
	}
	if b, ok = appendPKConstraints(b, p.PKConstraints); !ok {
		return b, false
	}
	if b, ok = appendCompositeSnapshots(b, p.CompositeSnapshots); !ok {
		return b, false
	}
	if p.KeyChangeDelete {
		b = append(b, `,"key_change_delete":true`...)
	}
	return append(b, '}'), true
}

// appendStringField appends `,"name":"value"` unless value is empty (every
// string field of Position is omitempty). ok is false when value is not plain.
func appendStringField(b []byte, name, value string) ([]byte, bool) {
	if value == "" {
		return b, true
	}
	b = append(b, ',', '"')
	b = append(b, name...)
	b = append(b, '"', ':')
	return appendPlainString(b, value)
}

// appendPlainString appends s between quotes when it is plain: printable
// ASCII (0x20 to 0x7e) without '"', '\', '<', '>' or '&'. For such a string
// that is what encoding/json writes, with or without HTML escaping. ok is
// false for any other string, which is not written.
func appendPlainString(b []byte, s string) ([]byte, bool) {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c < 0x20 || c > 0x7e, c == '"', c == '\\', c == '<', c == '>', c == '&':
			return b, false
		}
	}
	b = append(b, '"')
	b = append(b, s...)
	return append(b, '"'), true
}

// appendSnapshots appends the "snapshots" field, omitted when m is empty.
func appendSnapshots(b []byte, m SnapshotPositions) (_ []byte, ok bool) {
	if len(m) == 0 {
		return b, true
	}
	b = append(b, `,"snapshots":{`...)
	var arr [32]string
	keys := arr[:0]
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		if b, ok = appendPlainString(b, k); !ok {
			return b, false
		}
		sp := m[k]
		b = append(b, `:{"last_read":`...)
		b = strconv.AppendInt(b, sp.LastRead, 10)
		b = append(b, `,"snapshot_end":`...)
		b = strconv.AppendInt(b, sp.SnapshotEnd, 10)
		if sp.FromMin {
			b = append(b, `,"from_min":true`...)
		}
		if sp.LowPassLastRead != nil {
			b = append(b, `,"low_pass_last_read":`...)
			b = strconv.AppendInt(b, *sp.LowPassLastRead, 10)
		}
		b = append(b, '}')
	}
	b = append(b, '}')
	return b, true
}

// appendSchemaHistory appends the "schema_history" field, omitted when m is
// empty.
func appendSchemaHistory(b []byte, m SchemaHistories) (_ []byte, ok bool) {
	if len(m) == 0 {
		return b, true
	}
	b = append(b, `,"schema_history":{`...)
	var arr [64]string
	keys := arr[:0]
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		if b, ok = appendPlainString(b, k); !ok {
			return b, false
		}
		b = append(b, ':')
		versions := m[k]
		if versions == nil {
			// encoding/json writes a nil slice as null and an empty one as [].
			b = append(b, `null`...)
			continue
		}
		b = append(b, '[')
		for j, v := range versions {
			if j > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"hash":`...)
			if b, ok = appendPlainString(b, v.ColumnSetHash); !ok {
				return b, false
			}
			if v.FirstSeenLSN != "" {
				b = append(b, `,"first_seen_lsn":`...)
				if b, ok = appendPlainString(b, v.FirstSeenLSN); !ok {
					return b, false
				}
			}
			b = append(b, '}')
		}
		b = append(b, ']')
	}
	b = append(b, '}')
	return b, true
}

// sortedKeys returns the keys of m in ascending order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// appendKeyColumns appends the "key_columns" field, omitted when m is
// empty. A nil column list is null and an empty one [], as encoding/json
// writes them.
func appendKeyColumns(b []byte, m map[string][]string) (_ []byte, ok bool) {
	if len(m) == 0 {
		return b, true
	}
	b = append(b, `,"key_columns":{`...)
	for i, k := range sortedKeys(m) {
		if i > 0 {
			b = append(b, ',')
		}
		if b, ok = appendPlainString(b, k); !ok {
			return b, false
		}
		b = append(b, ':')
		cols := m[k]
		if cols == nil {
			b = append(b, `null`...)
			continue
		}
		b = append(b, '[')
		for j, c := range cols {
			if j > 0 {
				b = append(b, ',')
			}
			if b, ok = appendPlainString(b, c); !ok {
				return b, false
			}
		}
		b = append(b, ']')
	}
	return append(b, '}'), true
}

// appendCompositeSnapshots appends the "composite_snapshots" field, omitted
// when m is empty.
func appendCompositeSnapshots(b []byte, m CompositeSnapshotPositions) (_ []byte, ok bool) {
	if len(m) == 0 {
		return b, true
	}
	b = append(b, `,"composite_snapshots":{`...)
	for i, k := range sortedKeys(m) {
		if i > 0 {
			b = append(b, ',')
		}
		if b, ok = appendPlainString(b, k); !ok {
			return b, false
		}
		e := m[k]
		b = append(b, `:{"last_read":`...)
		b = appendInt64s(b, e.LastRead)
		b = append(b, `,"snapshot_end":`...)
		b = appendInt64s(b, e.SnapshotEnd)
		b = append(b, '}')
	}
	return append(b, '}'), true
}

// appendInt64s appends a []int64 as encoding/json does: null for nil.
func appendInt64s(b []byte, v []int64) []byte {
	if v == nil {
		return append(b, `null`...)
	}
	b = append(b, '[')
	for i, n := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, n, 10)
	}
	return append(b, ']')
}

// appendPKConstraints appends the "pk_constraints" field, omitted when m is empty.
func appendPKConstraints(b []byte, m map[string]uint32) (_ []byte, ok bool) {
	if len(m) == 0 {
		return b, true
	}
	b = append(b, `,"pk_constraints":{`...)
	for i, k := range sortedKeys(m) {
		if i > 0 {
			b = append(b, ',')
		}
		if b, ok = appendPlainString(b, k); !ok {
			return b, false
		}
		b = append(b, ':')
		b = strconv.AppendUint(b, uint64(m[k]), 10)
	}
	return append(b, '}'), true
}
