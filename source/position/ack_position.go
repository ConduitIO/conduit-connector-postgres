// Copyright © 2024 Meroxa, Inc.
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
	"math"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/jackc/pglogrepl"
)

// AckPosition is the part of a CDC position that CDCIterator.Ack reads: the
// type, the change's LSN and the change key. It is what ParseAckPosition
// returns instead of a Position, so the SchemaHistory, which grows with the
// number of tables in the pipeline (#482), is neither held nor allocated.
type AckPosition struct {
	Type        Type
	LastLSN     string
	TxCommitLSN string
	TxSeq       uint64
}

// ForAck returns the fields of p that AckPosition holds.
func (p Position) ForAck() AckPosition {
	return AckPosition{Type: p.Type, LastLSN: p.LastLSN, TxCommitLSN: p.TxCommitLSN, TxSeq: p.TxSeq}
}

// LSN is Position.LSN of the position this was parsed from.
func (a AckPosition) LSN() (pglogrepl.LSN, error) {
	return Position{LastLSN: a.LastLSN}.LSN()
}

// TxCommit is Position.TxCommit of the position this was parsed from.
func (a AckPosition) TxCommit() (pglogrepl.LSN, error) {
	return Position{TxCommitLSN: a.TxCommitLSN}.TxCommit()
}

// ParseAckPosition reads the fields of AckPosition from sdkPos. It succeeds
// exactly when ParseSDKPosition does, with the same values, and fails with the
// same error. It does not decode the SchemaHistory, which at 50 tables is most
// of a position and nearly all of what ParseSDKPosition spends (#482).
//
// How it can promise that. scanAckPosition accepts a document only when it is
// the exact shape ToSDKPosition writes: a JSON object whose keys are the
// names of Position's fields, spelled as they are, each with a value that
// encoding/json decodes into that field without error, and a schema_history
// of the shape SchemaHistories decodes without error. Every such document is
// valid JSON that ParseSDKPosition parses to the values scanAckPosition
// returns. Everything else, which includes every malformed, truncated or
// mistyped document, a key in another case or with an escape, a null, a
// number with a fraction or an exponent, a snapshot position and any field
// this build does not know, is handed to ParseSDKPosition unchanged, so its
// result and its error are the full parse's by construction. The scanner
// answers "I am sure" or says nothing; it never decides that a document is
// invalid. TestParseAckPosition_PropertyAgreesWithFullParse holds the two to
// each other over damaged and mistyped documents.
//
// Use it only where nothing reads the history. A caller that compares or
// carries the history needs ParseSDKPosition.
func ParseAckPosition(sdkPos opencdc.Position) (AckPosition, error) {
	if a, ok := scanAckPosition(sdkPos); ok {
		return a, nil
	}
	p, err := ParseSDKPosition(sdkPos)
	if err != nil {
		return AckPosition{}, err
	}
	return p.ForAck(), nil
}

// scanAckPosition is the single pass of ParseAckPosition. ok is false when b
// is not exactly the shape it vouches for; a is then meaningless.
func scanAckPosition(b []byte) (a AckPosition, ok bool) {
	s := scanner{b: b}
	if s.skipSpace(); !s.byte('{') {
		return a, false
	}
	if s.skipSpace(); s.byte('}') {
		return a, s.end()
	}
	for {
		s.skipSpace()
		key, kok := s.key()
		if !kok {
			return a, false
		}
		if s.skipSpace(); !s.byte(':') {
			return a, false
		}
		s.skipSpace()

		if !s.field(key, &a) {
			return a, false
		}

		if s.skipSpace(); s.byte('}') {
			return a, s.end()
		}
		if !s.byte(',') {
			return a, false
		}
	}
}

const maxInt32 = math.MaxInt32

// field consumes the value of key, storing the ones AckPosition holds in a. It
// accepts exactly the values encoding/json decodes into the field's Go type
// without error.
func (s *scanner) field(key ackKey, a *AckPosition) bool {
	var ok bool
	switch key {
	case keyType:
		var mag uint64
		var neg bool
		mag, neg, ok = s.integer(maxInt32, maxInt32+1)
		n := int64(mag) //nolint:gosec // at most maxInt32+1, checked by integer
		if neg {
			n = -n
		}
		a.Type = Type(n)
	case keyLastLSN:
		a.LastLSN, ok = s.asciiString()
	case keyTxCommitLSN:
		a.TxCommitLSN, ok = s.asciiString()
	case keyTxSeq:
		a.TxSeq, _, ok = s.integer(math.MaxUint64, 0)
	case keyVersion, keyTimeline:
		_, _, ok = s.integer(maxInt32, maxInt32+1)
	case keyTxXid:
		_, _, ok = s.integer(math.MaxUint32, 0)
	case keyTxCommitTime:
		_, _, ok = s.integer(math.MaxInt64, math.MaxInt64+1)
	case keyLowWatermark, keyDriftMarker, keySlotIdentity, keySystemIdentifier:
		ok = s.skipString()
	case keyLowKeyGap, keyKeyChangeDelete:
		ok = s.literal("true") || s.literal("false")
	case keyKeyColumns:
		ok = s.compositeKeys()
	case keyPKConstraints:
		ok = s.pkConstraints()
	case keySchemaHistory:
		ok = s.history()
	}
	return ok
}

// scanner reads the JSON ParseAckPosition vouches for. Every method either
// consumes what it names and reports true, or reports false; after a false
// the scanner is not used again.
type scanner struct {
	b []byte
	i int
}

func (s *scanner) skipSpace() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\r', '\n':
			s.i++
		default:
			return
		}
	}
}

func (s *scanner) end() bool {
	s.skipSpace()
	return s.i == len(s.b)
}

func (s *scanner) byte(c byte) bool {
	if s.i < len(s.b) && s.b[s.i] == c {
		s.i++
		return true
	}
	return false
}

func (s *scanner) literal(lit string) bool {
	if len(s.b)-s.i >= len(lit) && string(s.b[s.i:s.i+len(lit)]) == lit {
		s.i += len(lit)
		return true
	}
	return false
}

// key consumes an object key spelled as one of Position's JSON names. Only
// those names, in that case and without escapes, are returned: encoding/json
// also matches a field by another case, and a key it does not know it
// ignores, but a document with either takes the full parse.
func (s *scanner) key() (ackKey, bool) {
	start := s.i
	if !s.byte('"') {
		return keyUnknown, false
	}
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c == '"' {
			s.i++
			k := knownKey(s.b[start+1 : s.i-1])
			return k, k != keyUnknown
		}
		if c < 0x20 || c == '\\' || c >= 0x80 {
			return keyUnknown, false
		}
		s.i++
	}
	return keyUnknown, false
}

// ackKey names a top-level key of a position that scanAckPosition knows.
type ackKey int

const (
	keyUnknown ackKey = iota
	keyVersion
	keyType
	keyLastLSN
	keyLowWatermark
	keySchemaHistory
	keyTxCommitLSN
	keyTxSeq
	keyDriftMarker
	keySlotIdentity
	keySystemIdentifier
	keyTimeline
	keyTxXid
	keyTxCommitTime
	keyLowKeyGap
	keyKeyChangeDelete
	keyKeyColumns
	keyPKConstraints
)

func knownKey(k []byte) ackKey {
	switch string(k) { // the compiler does not allocate for this conversion
	case "version":
		return keyVersion
	case "type":
		return keyType
	case "last_lsn":
		return keyLastLSN
	case "snapshot_low_watermark_lsn":
		return keyLowWatermark
	case "schema_history":
		return keySchemaHistory
	case "tx_commit_lsn":
		return keyTxCommitLSN
	case "tx_seq":
		return keyTxSeq
	case "schema_drift_marker":
		return keyDriftMarker
	case "slot_identity":
		return keySlotIdentity
	case "system_identifier":
		return keySystemIdentifier
	case "timeline":
		return keyTimeline
	case "tx_xid":
		return keyTxXid
	case "tx_commit_time":
		return keyTxCommitTime
	case "low_key_gap_checked":
		return keyLowKeyGap
	case "key_change_delete":
		return keyKeyChangeDelete
	case "key_columns":
		return keyKeyColumns
	case "pk_constraints":
		return keyPKConstraints
	}
	return keyUnknown
}

// integer consumes a JSON integer and returns its magnitude and sign if it
// fits the range [-maxNeg, maxPos]; a minus sign is accepted only when maxNeg
// is not zero. Leading zeros and "-0" are refused, and so are fractions and
// exponents (the caller's next-token check refuses them: after the digits
// only a ',' or a '}' is accepted). The ranges are those of the Go type the
// field decodes into, so a value encoding/json would refuse as an overflow is
// refused here too. For the platform-sized int the range of an int32 is used,
// which is narrower than int on 64 bits and equal on 32.
func (s *scanner) integer(maxPos, maxNeg uint64) (mag uint64, neg, ok bool) {
	neg = maxNeg != 0 && s.byte('-')
	start := s.i
	for s.i < len(s.b) && s.b[s.i] >= '0' && s.b[s.i] <= '9' {
		d := uint64(s.b[s.i] - '0')
		if mag > (math.MaxUint64-d)/10 {
			return 0, false, false // overflows even a uint64
		}
		mag = mag*10 + d
		s.i++
	}
	n := s.i - start
	if n == 0 || (s.b[start] == '0' && (n > 1 || neg)) {
		return 0, false, false
	}
	if neg {
		return mag, true, mag <= maxNeg
	}
	return mag, false, mag <= maxPos
}

// skipString consumes a string without escapes or control characters. Bytes
// of 0x80 and above are accepted: UTF-8 that is not valid is replaced by
// encoding/json, never refused, and the value is not used.
func (s *scanner) skipString() bool {
	_, ok := s.str(false)
	return ok
}

// asciiString consumes a string of printable ASCII without escapes and
// returns it. Anything else could decode to different bytes, so it is refused.
func (s *scanner) asciiString() (string, bool) {
	raw, ok := s.str(true)
	return string(raw), ok
}

// str returns the bytes between the quotes, aliasing the input.
func (s *scanner) str(ascii bool) ([]byte, bool) {
	if !s.byte('"') {
		return nil, false
	}
	start := s.i
	for s.i < len(s.b) {
		c := s.b[s.i]
		switch {
		case c == '"':
			s.i++
			return s.b[start : s.i-1], true
		case c == '\\' && !ascii:
			// A valid escape decodes without error, a lone surrogate
			// included. The decoded value is not used.
			if !s.escape() {
				return nil, false
			}
			continue
		case c < 0x20 || c == '\\' || (ascii && c >= 0x80):
			return nil, false
		}
		s.i++
	}
	return nil, false
}

// escape consumes one JSON escape sequence, at the backslash.
func (s *scanner) escape() bool {
	if len(s.b)-s.i < 2 {
		return false
	}
	switch s.b[s.i+1] {
	case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		s.i += 2
		return true
	case 'u':
		if len(s.b)-s.i < 6 {
			return false
		}
		for _, c := range s.b[s.i+2 : s.i+6] {
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return false
			}
		}
		s.i += 6
		return true
	}
	return false
}

// history consumes schema_history in the shape the connector writes:
//
//	null | {"<table>": null | [ null | {"hash": null|"..", "first_seen_lsn": null|".."} ... ] ...}
//
// A table name may be any string without escapes. The keys of a version must
// be spelled exactly "hash" and "first_seen_lsn" with a string or null value.
// Returning false never makes the parse wrong, only slower; returning true for
// a value SchemaHistories would reject would, so every branch is the
// narrowest one.
func (s *scanner) history() bool {
	if s.literal("null") {
		return true
	}
	if !s.byte('{') {
		return false
	}
	if s.skipSpace(); s.byte('}') {
		return true
	}
	for {
		s.skipSpace()
		if !s.skipString() { // table name
			return false
		}
		if s.skipSpace(); !s.byte(':') {
			return false
		}
		s.skipSpace()
		if !s.literal("null") && !s.versions() {
			return false
		}
		if s.skipSpace(); s.byte('}') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}

// versions consumes an array of null or version objects.
func (s *scanner) versions() bool {
	if !s.byte('[') {
		return false
	}
	if s.skipSpace(); s.byte(']') {
		return true
	}
	for {
		s.skipSpace()
		if !s.literal("null") && !s.version() {
			return false
		}
		if s.skipSpace(); s.byte(']') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}

// version consumes {"hash": ..., "first_seen_lsn": ...}, each value a string
// or null.
func (s *scanner) version() bool {
	if !s.byte('{') {
		return false
	}
	if s.skipSpace(); s.byte('}') {
		return true
	}
	for {
		s.skipSpace()
		if !s.literal(`"hash"`) && !s.literal(`"first_seen_lsn"`) {
			return false
		}
		if s.skipSpace(); !s.byte(':') {
			return false
		}
		s.skipSpace()
		if !s.literal("null") && !s.skipString() {
			return false
		}
		if s.skipSpace(); s.byte('}') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}

// compositeKeys consumes the value of key_columns: null, or an object of
// table name to an array of column names (null or strings), the shape
// map[string][]string decodes without error. The names are not kept; the ack
// reads none of them.
func (s *scanner) compositeKeys() bool {
	if s.literal("null") {
		return true
	}
	if !s.byte('{') {
		return false
	}
	if s.skipSpace(); s.byte('}') {
		return true
	}
	for {
		s.skipSpace()
		if !s.skipString() { // table name
			return false
		}
		if s.skipSpace(); !s.byte(':') {
			return false
		}
		s.skipSpace()
		if !s.stringArray() {
			return false
		}
		if s.skipSpace(); s.byte('}') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}

// stringArray consumes null or an array of strings.
func (s *scanner) stringArray() bool {
	if s.literal("null") {
		return true
	}
	if !s.byte('[') {
		return false
	}
	if s.skipSpace(); s.byte(']') {
		return true
	}
	for {
		s.skipSpace()
		if !s.skipString() {
			return false
		}
		if s.skipSpace(); s.byte(']') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}

// pkConstraints consumes the value of pk_constraints: null, or an object of
// table name to a uint32, the shape map[string]uint32 decodes without error.
func (s *scanner) pkConstraints() bool {
	if s.literal("null") {
		return true
	}
	if !s.byte('{') {
		return false
	}
	if s.skipSpace(); s.byte('}') {
		return true
	}
	for {
		s.skipSpace()
		if !s.skipString() { // table name
			return false
		}
		if s.skipSpace(); !s.byte(':') {
			return false
		}
		s.skipSpace()
		if _, _, ok := s.integer(math.MaxUint32, 0); !ok {
			return false
		}
		if s.skipSpace(); s.byte('}') {
			return true
		}
		if !s.byte(',') {
			return false
		}
	}
}
