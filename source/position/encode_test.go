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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

// The oracle for every test here is marshalReference, which is
// json.Marshal(Position): ToSDKPosition's bytes before the direct encoder.
// The encoder is correct when ToSDKPosition(p) equals it byte for byte for
// every position, and fast when it writes the bytes itself instead of
// falling back (the second assertion of the property).

// plainString is the encoder's notion of a plain string, written out
// independently of it: printable ASCII without the five characters
// encoding/json escapes or the encoder refuses.
func plainString(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool {
		return r < 0x20 || r > 0x7e || r == '"' || r == '\\' || r == '<' || r == '>' || r == '&'
	}) < 0
}

// oddNames are the table names and strings where escaping differs: quotes,
// backslash, HTML characters, control characters, DEL, non-ASCII, the line
// and paragraph separators encoding/json escapes, invalid UTF-8, an empty
// name, the byte-order mark and a NUL.
var oddNames = []string{
	"", `a"b`, `a\b`, "a<b>c&d", "a\nb", "a\tb", "a\x00b", "a\x1fb", "a\x7fb", "tábla", "表",
	"a b", "a b", "a\xffb", "a\xc3", "\xef\xbb\xbfa", "😀", `"`, `\`, "public.My Table",
	"public.t'1", "public.a/b", "public.\"Quoted\"",
}

// genString draws a string that is plain most of the time and odd often
// enough to exercise the fallback.
func genString(t *rapid.T, label string) string {
	switch rapid.IntRange(0, 5).Draw(t, label+" kind") {
	case 0:
		return rapid.SampledFrom(oddNames).Draw(t, label+" odd")
	case 1:
		return rapid.String().Draw(t, label+" unicode")
	case 2:
		return string(rapid.SliceOfN(rapid.Byte(), 0, 12).Draw(t, label+" bytes"))
	default:
		return rapid.StringMatching(`[A-Za-z0-9_./ -]{0,24}`).Draw(t, label+" plain")
	}
}

// genField is genString for fields that are plain in every real
// position (LSNs, hashes, identities): mostly plain, sometimes anything.
func genField(t *rapid.T, label string) string {
	if rapid.IntRange(0, 9).Draw(t, label+" odd?") == 0 {
		return genString(t, label)
	}
	switch rapid.IntRange(0, 2).Draw(t, label+" form") {
	case 0:
		return ""
	case 1:
		return genLSN(t, label)
	default:
		return rapid.StringMatching(`[0-9a-f]{16,64}`).Draw(t, label+" hex")
	}
}

// genAnyPosition draws every shape of Position, not only the ones the
// connector writes: any type and version, nil, empty and filled maps and
// slices, boundary integers and odd strings.
func genAnyPosition(t *rapid.T) Position {
	p := Position{
		Version:                 rapid.IntRange(-2, 9).Draw(t, "version"),
		Type:                    Type(rapid.IntRange(-2, 5).Draw(t, "type")),
		LastLSN:                 genField(t, "last lsn"),
		SnapshotLowWatermarkLSN: genField(t, "low watermark"),
		TxCommitLSN:             genField(t, "tx commit lsn"),
		TxSeq:                   rapid.OneOf(rapid.Just(uint64(0)), rapid.Uint64()).Draw(t, "tx seq"),
		SchemaDriftMarker:       genField(t, "drift marker"),
		SlotIdentity:            genField(t, "slot identity"),
		SystemIdentifier:        genField(t, "system identifier"),
		Timeline:                rapid.OneOf(rapid.Just(int32(0)), rapid.Int32()).Draw(t, "timeline"),
		TxXid:                   rapid.OneOf(rapid.Just(uint32(0)), rapid.Uint32()).Draw(t, "tx xid"),
		TxCommitTime:            rapid.OneOf(rapid.Just(int64(0)), rapid.Int64()).Draw(t, "tx commit time"),
		LowKeyGapChecked:        rapid.Bool().Draw(t, "low key gap checked"),
		KeyChangeDelete:         rapid.Bool().Draw(t, "key change delete"),
	}

	switch rapid.IntRange(0, 2).Draw(t, "snapshots kind") {
	case 1:
		p.Snapshots = SnapshotPositions{}
	case 2:
		p.Snapshots = SnapshotPositions{}
		for range rapid.IntRange(1, 40).Draw(t, "snapshot tables") {
			sp := SnapshotPosition{
				LastRead:    rapid.Int64().Draw(t, "last read"),
				SnapshotEnd: rapid.Int64().Draw(t, "snapshot end"),
				FromMin:     rapid.Bool().Draw(t, "from min"),
			}
			if rapid.Bool().Draw(t, "low pass set") {
				// A pointer to zero is written; only nil is omitted.
				k := rapid.OneOf(rapid.Just(int64(0)), rapid.Int64()).Draw(t, "low pass last read")
				sp.LowPassLastRead = &k
			}
			p.Snapshots[genString(t, "snapshot table")] = sp
		}
	}

	switch rapid.IntRange(0, 2).Draw(t, "history kind") {
	case 1:
		p.SchemaHistory = SchemaHistories{}
	case 2:
		p.SchemaHistory = SchemaHistories{}
		for range rapid.IntRange(1, 80).Draw(t, "history tables") {
			var versions []SchemaVersion
			switch rapid.IntRange(0, 3).Draw(t, "versions kind") {
			case 0: // nil: written as null
			case 1:
				versions = []SchemaVersion{} // empty: written as []
			default:
				for range rapid.IntRange(1, 10).Draw(t, "versions") {
					versions = append(versions, SchemaVersion{
						ColumnSetHash: genField(t, "hash"),
						FirstSeenLSN:  genField(t, "first seen"),
					})
				}
			}
			p.SchemaHistory[genString(t, "history table")] = versions
		}
	}
	return p
}

// allPlain reports whether every string in p is plain.
func allPlain(p Position) bool {
	for _, s := range []string{p.LastLSN, p.SnapshotLowWatermarkLSN, p.TxCommitLSN, p.SchemaDriftMarker,
		p.SlotIdentity, p.SystemIdentifier} {
		if !plainString(s) {
			return false
		}
	}
	for k := range p.Snapshots {
		if !plainString(k) {
			return false
		}
	}
	for k, cols := range p.KeyColumns {
		if !plainString(k) {
			return false
		}
		for _, c := range cols {
			if !plainString(c) {
				return false
			}
		}
	}
	for k := range p.PKConstraints {
		if !plainString(k) {
			return false
		}
	}
	for k := range p.CompositeSnapshots {
		if !plainString(k) {
			return false
		}
	}
	for k, vs := range p.SchemaHistory {
		if !plainString(k) {
			return false
		}
		for _, v := range vs {
			if !plainString(v.ColumnSetHash) || !plainString(v.FirstSeenLSN) {
				return false
			}
		}
	}
	return true
}

// checkEncoding asserts the two properties of the encoder for one position:
// ToSDKPosition equals json.Marshal of the stamped position, and the encoder
// itself (appendPosition) writes those bytes whenever it answers, and answers
// whenever every string is plain.
func checkEncoding(t interface {
	Helper()
	Fatalf(string, ...any)
}, p Position) {
	t.Helper()

	want := marshalReference(p.Stamped())
	if got := p.ToSDKPosition(); !bytes.Equal(got, want) {
		t.Fatalf("ToSDKPosition differs from json.Marshal\n got: %q\nwant: %q", got, want)
	}

	raw := marshalReference(p)
	got, ok := appendPosition(nil, p)
	if ok && !bytes.Equal(got, raw) {
		t.Fatalf("appendPosition differs from json.Marshal\n got: %q\nwant: %q", got, raw)
	}
	if plain := allPlain(p); ok != plain {
		t.Fatalf("appendPosition answered ok=%v, every string plain=%v, for %q", ok, plain, raw)
	}
}

// TestPosition_EncodePropertyEqualsMarshal: for every position, plain or
// odd, the bytes ToSDKPosition returns are json.Marshal's.
func TestPosition_EncodePropertyEqualsMarshal(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		checkEncoding(t, genAnyPosition(t))
	})
}

// TestPosition_EncodePropertyConnectorPositions: the positions the connector
// writes (genPosition, with the clean names a real database has) take the
// direct path and equal json.Marshal.
func TestPosition_EncodePropertyConnectorPositions(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPosition(t)
		checkEncoding(t, p)
		if allPlain(p) {
			if _, ok := appendPosition(nil, p.Stamped()); !ok {
				t.Fatalf("a position with plain strings did not take the direct path")
			}
		}
	})
}

// TestPosition_EncodeFallsBackOnEscapableStrings pins the cases where the
// encoder must not write the string itself, in every field that holds one.
// It is what kills the removal of the fallback guard in marshalStamped.
func TestPosition_EncodeFallsBackOnEscapableStrings(t *testing.T) {
	for _, name := range oddNames[1:] {
		if plainString(name) {
			continue
		}
		fields := map[string]Position{
			"snapshot table":    {Type: TypeSnapshot, Snapshots: SnapshotPositions{name: {LastRead: 1}}},
			"history table":     {Type: TypeCDC, SchemaHistory: SchemaHistories{name: {{ColumnSetHash: "ab"}}}},
			"hash":              {Type: TypeCDC, SchemaHistory: SchemaHistories{"public.t": {{ColumnSetHash: name}}}},
			"first seen":        {Type: TypeCDC, SchemaHistory: SchemaHistories{"public.t": {{ColumnSetHash: "ab", FirstSeenLSN: name}}}},
			"last lsn":          {Type: TypeCDC, LastLSN: name},
			"watermark":         {Type: TypeCDC, SnapshotLowWatermarkLSN: name},
			"tx commit lsn":     {Type: TypeCDC, TxCommitLSN: name},
			"drift marker":      {Type: TypeCDC, SchemaDriftMarker: name},
			"slot identity":     {Type: TypeCDC, SlotIdentity: name},
			"system identifier": {Type: TypeCDC, SystemIdentifier: name},
		}
		for field, p := range fields {
			t.Run(fmt.Sprintf("%s/%q", field, name), func(t *testing.T) {
				if _, ok := appendPosition(nil, p); ok {
					t.Fatalf("the encoder wrote %q", name)
				}
				checkEncoding(t, p)
			})
		}
	}
}

// TestPosition_EncodeWritesPlainPositionsDirectly: the shapes the connector
// writes take the direct path.
func TestPosition_EncodeWritesPlainPositionsDirectly(t *testing.T) {
	p := Position{Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 7,
		SlotIdentity: strings.Repeat("ab", 32), SystemIdentifier: "7396118419123456789", Timeline: 1,
		TxXid: 4242, TxCommitTime: 1767225600000000, LowKeyGapChecked: true,
		SchemaHistory: SchemaHistories{"public.a": {{ColumnSetHash: "3f9a0c1d2b4e5f60"}}, "public.b": {{ColumnSetHash: "00112233445566aa"}}},
		Snapshots:     SnapshotPositions{"public.a": {LastRead: 4, SnapshotEnd: 9, FromMin: true}}}
	if _, ok := appendPosition(nil, p); !ok {
		t.Fatal("a position with plain strings did not take the direct path")
	}
	checkEncoding(t, p)
}

// TestPosition_EncodeFixtures: every committed position fixture (one per
// writer version), read and written again, equals json.Marshal.
func TestPosition_EncodeFixtures(t *testing.T) {
	files, err := filepath.Glob("testdata/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		p, err := ParseSDKPosition(raw)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		checkEncoding(t, p)
	}
}

// TestPosition_EncodeResultIsNotShared: two positions never share a backing
// array, the pooled buffer is not handed out.
func TestPosition_EncodeResultIsNotShared(t *testing.T) {
	a := Position{Type: TypeCDC, LastLSN: "0/1"}.ToSDKPosition()
	keep := bytes.Clone(a)
	for i := range 100 {
		_ = Position{Type: TypeCDC, LastLSN: fmt.Sprintf("0/%X", i+2)}.ToSDKPosition()
	}
	if !bytes.Equal(a, keep) {
		t.Fatalf("a returned position changed after later ones were encoded: %q, was %q", a, keep)
	}
}

// FuzzPositionEncode is a differential fuzz of ToSDKPosition against
// json.Marshal over positions built from arbitrary strings and integers. The
// seeds run in the normal `go test`.
func FuzzPositionEncode(f *testing.F) {
	f.Add(6, 2, "public.t", "0/16B3A10", "3f9a0c1d2b4e5f60", "", "", "ab", "7396118419123456789", int32(1), uint32(4242), int64(1767225600000000), uint64(7), true, uint8(0))
	for i, s := range oddNames {
		f.Add(i, i%3, s, s, s, s, s, s, s, int32(-1), uint32(1<<31), int64(-1), uint64(1<<63), i%2 == 0, uint8(i))
	}
	f.Fuzz(func(t *testing.T, version, typ int, table, lsn, hash, firstSeen, marker, slot, sysID string,
		timeline int32, xid uint32, commitTime int64, seq uint64, flag bool, shape uint8) {
		p := Position{
			Version: version, Type: Type(typ),
			LastLSN: lsn, SnapshotLowWatermarkLSN: firstSeen, TxCommitLSN: lsn,
			TxSeq: seq, SchemaDriftMarker: marker, SlotIdentity: slot, SystemIdentifier: sysID,
			Timeline: timeline, TxXid: xid, TxCommitTime: commitTime, LowKeyGapChecked: flag,
		}
		low := commitTime ^ 1
		switch shape % 4 {
		case 1:
			p.Snapshots = SnapshotPositions{}
			p.SchemaHistory = SchemaHistories{}
		case 2:
			p.Snapshots = SnapshotPositions{table: {LastRead: commitTime, SnapshotEnd: int64(xid), FromMin: flag, LowPassLastRead: &low}, "b": {}}
			p.SchemaHistory = SchemaHistories{table: nil, "z": {}}
		case 3:
			p.Snapshots = SnapshotPositions{table: {LastRead: 1, SnapshotEnd: 2}}
			p.SchemaHistory = SchemaHistories{table: {{ColumnSetHash: hash, FirstSeenLSN: firstSeen}, {ColumnSetHash: hash}}, "a" + table: {{ColumnSetHash: hash}}}
		}
		checkEncoding(t, p)
	})
}

// historyOf builds a steady-state schema history of n tables.
func historyOf(n int) SchemaHistories {
	h := make(SchemaHistories, n)
	for i := range n {
		h[fmt.Sprintf("public.some_reasonably_named_table_%03d", i)] = []SchemaVersion{{ColumnSetHash: "3f9a0c1d2b4e5f60"}}
	}
	return h
}

// BenchmarkToSDKPosition compares json.Marshal (the reference) with the
// direct encoder on a position as the CDC parity arm writes it, at 1, 10 and
// 50 tables in the schema history.
func BenchmarkToSDKPosition(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		p := Position{Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 7,
			SlotIdentity: strings.Repeat("ab", 32), SystemIdentifier: "7396118419123456789", Timeline: 1,
			TxXid: 4242, TxCommitTime: 1767225600000000, LowKeyGapChecked: true, SchemaHistory: historyOf(tables)}
		b.Run(fmt.Sprintf("json.Marshal/tables=%d", tables), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = marshalReference(p.Stamped())
			}
		})
		b.Run(fmt.Sprintf("direct/tables=%d", tables), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = p.ToSDKPosition()
			}
		})
	}
}
