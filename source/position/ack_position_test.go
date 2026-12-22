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
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// agreeWithFullParse fails unless ParseAckPosition and ParseSDKPosition say
// the same thing about sdkPos: both succeed or both fail with the same error
// text, and on success the four fields Ack reads and the LSNs derived from
// them are equal, errors included.
func agreeWithFullParse(t interface {
	Helper()
	Fatalf(string, ...any)
}, sdkPos opencdc.Position) {
	t.Helper()

	full, ferr := ParseSDKPosition(sdkPos)
	light, lerr := ParseAckPosition(sdkPos)

	if (ferr == nil) != (lerr == nil) {
		t.Fatalf("%q: full parse error %v, ack parse error %v", sdkPos, ferr, lerr)
	}
	if ferr != nil {
		if ferr.Error() != lerr.Error() {
			t.Fatalf("%q: full parse error %q, ack parse error %q", sdkPos, ferr, lerr)
		}
		return
	}

	if light.Type != full.Type || light.LastLSN != full.LastLSN ||
		light.TxCommitLSN != full.TxCommitLSN || light.TxSeq != full.TxSeq {
		t.Fatalf("%q: full parse (%v %q %q %d), ack parse (%v %q %q %d)", sdkPos,
			full.Type, full.LastLSN, full.TxCommitLSN, full.TxSeq,
			light.Type, light.LastLSN, light.TxCommitLSN, light.TxSeq)
	}

	fl, fe := full.LSN()
	ll, le := light.LSN()
	if fl != ll || !sameErr(fe, le) {
		t.Fatalf("%q: LSN: full (%s, %v), ack (%s, %v)", sdkPos, fl, fe, ll, le)
	}
	fc, fe := full.TxCommit()
	lc, le := light.TxCommit()
	if fc != lc || !sameErr(fe, le) {
		t.Fatalf("%q: TxCommit: full (%s, %v), ack (%s, %v)", sdkPos, fc, fe, lc, le)
	}
}

func sameErr(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Error() == b.Error()
}

// TestParseAckPosition_Cases pins the inputs where skipping SchemaHistory
// could change the outcome: every shape of schema_history the full parse
// accepts or refuses, and every other field refusing the wrong type.
func TestParseAckPosition_Cases(t *testing.T) {
	const head = `{"type":2,"last_lsn":"0/16B3A10","tx_commit_lsn":"0/16B3A20","tx_seq":3`
	cases := map[string]string{
		"empty":                     ``,
		"null":                      `null`,
		"empty object":              `{}`,
		"not an object":             `[1,2]`,
		"number":                    `7`,
		"truncated":                 head,
		"truncated in history":      head + `,"schema_history":{"public.a":[{"hash":"ab`,
		"garbage":                   `not json`,
		"trailing garbage":          head + `} x`,
		"type is a string":          `{"type":"CDC"}`,
		"type out of range":         `{"type":9,"last_lsn":"0/1"}`,
		"type negative":             `{"type":-1,"last_lsn":"0/1"}`,
		"snapshot type":             `{"type":1,"last_lsn":"0/1"}`,
		"initial type":              `{"type":0}`,
		"bad last lsn":              `{"type":2,"last_lsn":"zz"}`,
		"zero last lsn":             `{"type":2,"last_lsn":"0/0"}`,
		"bad commit lsn":            `{"type":2,"last_lsn":"0/1","tx_commit_lsn":"zz","tx_seq":1}`,
		"tx_seq is a string":        `{"type":2,"last_lsn":"0/1","tx_seq":"1"}`,
		"tx_seq negative":           `{"type":2,"last_lsn":"0/1","tx_seq":-1}`,
		"tx_seq fraction":           `{"type":2,"last_lsn":"0/1","tx_seq":1.5}`,
		"version is a string":       `{"version":"5","type":2,"last_lsn":"0/1"}`,
		"timeline overflow":         `{"type":2,"last_lsn":"0/1","timeline":99999999999}`,
		"tx_xid negative":           `{"type":2,"last_lsn":"0/1","tx_xid":-1}`,
		"low key gap is string":     `{"type":2,"last_lsn":"0/1","low_key_gap_checked":"yes"}`,
		"snapshots wrong type":      `{"type":2,"last_lsn":"0/1","snapshots":[]}`,
		"snapshot entry wrong":      `{"type":2,"last_lsn":"0/1","snapshots":{"t":{"last_read":"x"}}}`,
		"two errors, type first":    `{"type":"x","last_lsn":"0/1","schema_history":5}`,
		"two errors, history first": `{"schema_history":5,"type":"x","last_lsn":"0/1"}`,

		"tx_seq max uint64":        `{"type":2,"last_lsn":"0/1","tx_seq":18446744073709551615}`,
		"tx_seq overflow":          `{"type":2,"last_lsn":"0/1","tx_seq":18446744073709551616}`,
		"tx_seq 21 digits":         `{"type":2,"last_lsn":"0/1","tx_seq":100000000000000000000}`,
		"tx_seq leading zero":      `{"type":2,"last_lsn":"0/1","tx_seq":01}`,
		"tx_seq exponent":          `{"type":2,"last_lsn":"0/1","tx_seq":1e2}`,
		"tx_seq minus zero":        `{"type":2,"last_lsn":"0/1","tx_seq":-0}`,
		"type minus zero":          `{"type":-0,"last_lsn":"0/1"}`,
		"type huge":                `{"type":9223372036854775807,"last_lsn":"0/1"}`,
		"type overflow":            `{"type":9223372036854775808,"last_lsn":"0/1"}`,
		"timeline max":             `{"type":2,"last_lsn":"0/1","timeline":2147483647}`,
		"timeline over":            `{"type":2,"last_lsn":"0/1","timeline":2147483648}`,
		"timeline min":             `{"type":2,"last_lsn":"0/1","timeline":-2147483648}`,
		"timeline under":           `{"type":2,"last_lsn":"0/1","timeline":-2147483649}`,
		"tx_xid max":               `{"type":2,"last_lsn":"0/1","tx_xid":4294967295}`,
		"tx_xid over":              `{"type":2,"last_lsn":"0/1","tx_xid":4294967296}`,
		"tx_commit_time min":       `{"type":2,"last_lsn":"0/1","tx_commit_time":-9223372036854775808}`,
		"tx_commit_time under":     `{"type":2,"last_lsn":"0/1","tx_commit_time":-9223372036854775809}`,
		"tx_commit_time over":      `{"type":2,"last_lsn":"0/1","tx_commit_time":9223372036854775808}`,
		"lsn with escape":          `{"type":2,"last_lsn":"0\/1"}`,
		"lsn with non-ascii":       "{\"type\":2,\"last_lsn\":\"0/\xff1\"}",
		"lsn with control":         "{\"type\":2,\"last_lsn\":\"0/\t1\"}",
		"key with escape":          `{"ty\u0070e":2,"last_lsn":"0/1"}`,
		"key upper case":           `{"TYPE":"x","last_lsn":"0/1"}`,
		"key upper case valid":     `{"TYPE":1,"last_lsn":"0/2"}`,
		"unknown key":              `{"type":2,"last_lsn":"0/1","zzz":[1,{"a":null}]}`,
		"null values":              `{"type":null,"last_lsn":null,"tx_seq":null}`,
		"trailing comma":           `{"type":2,"last_lsn":"0/1",}`,
		"leading comma":            `{,"type":2}`,
		"missing colon":            `{"type" 2}`,
		"single quotes":            `{'type':2}`,
		"bool field true":          `{"type":2,"last_lsn":"0/1","low_key_gap_checked":true}`,
		"bool field truthy":        `{"type":2,"last_lsn":"0/1","low_key_gap_checked":tru}`,
		"escape in history name":   `{"type":2,"last_lsn":"0/1","schema_history":{"a\"b\u00e9\ud800":[{"hash":"x"}]}}`,
		"bad escape in history":    `{"type":2,"last_lsn":"0/1","schema_history":{"a\q":[{"hash":"x"}]}}`,
		"short unicode escape":     `{"type":2,"last_lsn":"0/1","schema_history":{"a\u12":[]}}`,
		"control in history name":  "{\"type\":2,\"last_lsn\":\"0/1\",\"schema_history\":{\"a\tb\":[]}}",
		"history value trailing":   head + `,"schema_history":{"a":[]} 5}`,
		"history nested comma":     head + `,"schema_history":{"a":[{"hash":"x"},]}}`,
		"history missing comma":    head + `,"schema_history":{"a":[{"hash":"x"}] "b":[]}}`,
		"history version no colon": head + `,"schema_history":{"a":[{"hash" "x"}]}}`,
		"history version no comma": head + `,"schema_history":{"a":[{"hash":"x" "first_seen_lsn":"y"}]}}`,

		"history valid":           head + `,"schema_history":{"public.a":[{"hash":"ab","first_seen_lsn":"0/1"},{"hash":"cd"}],"public.b":[{"hash":"ef"}]}}`,
		"history empty object":    head + `,"schema_history":{}}`,
		"history null":            head + `,"schema_history":null}`,
		"history table null":      head + `,"schema_history":{"a":null}}`,
		"history empty array":     head + `,"schema_history":{"a":[]}}`,
		"history element null":    head + `,"schema_history":{"a":[null]}}`,
		"history element empty":   head + `,"schema_history":{"a":[{}]}}`,
		"history is a number":     head + `,"schema_history":5}`,
		"history is a string":     head + `,"schema_history":"x"}`,
		"history is an array":     head + `,"schema_history":[]}`,
		"history table is object": head + `,"schema_history":{"a":{}}}`,
		"history table is number": head + `,"schema_history":{"a":1}}`,
		"history element number":  head + `,"schema_history":{"a":[1]}}`,
		"history element array":   head + `,"schema_history":{"a":[[]]}}`,
		"hash is a number":        head + `,"schema_history":{"a":[{"hash":5}]}}`,
		"hash is an object":       head + `,"schema_history":{"a":[{"hash":{}}]}}`,
		"hash is bool":            head + `,"schema_history":{"a":[{"hash":true}]}}`,
		"hash null":               head + `,"schema_history":{"a":[{"hash":null}]}}`,
		"first seen is a number":  head + `,"schema_history":{"a":[{"hash":"x","first_seen_lsn":1}]}}`,
		"hash upper case key":     head + `,"schema_history":{"a":[{"HASH":5}]}}`,
		"hash upper case valid":   head + `,"schema_history":{"a":[{"HASH":"x"}]}}`,
		"hash escaped key":        head + `,"schema_history":{"a":[{"hash":5}]}}`,
		"unknown key in version":  head + `,"schema_history":{"a":[{"hash":"x","extra":{"deep":[1,2,{"x":null}]}}]}}`,
		"duplicate hash":          head + `,"schema_history":{"a":[{"hash":"x","hash":7}]}}`,
		"duplicate history":       head + `,"schema_history":{"a":[{"hash":"x"}]},"schema_history":5}`,
		"duplicate history valid": head + `,"schema_history":5,"schema_history":{}}`,
		"history upper case":      head + `,"Schema_History":5}`,
		"history after bad lsn":   `{"type":2,"last_lsn":"zz","schema_history":{"a":[{"hash":5}]}}`,
		"escaped table name":      head + `,"schema_history":{"pub\"lic.é\\":[{"hash":"x\n "}]}}`,
		"whitespace":              "  " + head + " ,\n\"schema_history\" : { \"a\" : [ { \"hash\" : \"x\" } ] } } ",
		"invalid utf8 in history": head + ",\"schema_history\":{\"a\\xff\":[{\"hash\":\"\xff\"}]}}",
		"deeply nested unknown":   head + `,"schema_history":{"a":[{"hash":"x","z":` + strings.Repeat(`[`, 200) + strings.Repeat(`]`, 200) + `}]}}`,
		"unknown top level":       head + `,"future_field":{"a":[1,2]},"schema_history":{}}`,
		"snapshot position":       `{"type":1,"snapshots":{"public.a":{"last_read":4,"snapshot_end":9,"from_min":true}}}`,
		"version newer than ours": `{"version":99,"type":2,"last_lsn":"0/1"}`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			agreeWithFullParse(t, opencdc.Position(doc))
		})
	}
}

// TestParseAckPosition_NeverReadsHistory pins the point of the function: a
// valid history is not decoded, so parsing a position does not allocate in
// proportion to it.
func TestParseAckPosition_NeverReadsHistory(t *testing.T) {
	withTables := func(n int) Position {
		p := Position{Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 1,
			SchemaHistory: SchemaHistories{}}
		for i := range n {
			p.SchemaHistory[strings.Repeat("t", i+1)] = []SchemaVersion{
				{ColumnSetHash: strings.Repeat("a", 64), FirstSeenLSN: "0/16B3A10"},
				{ColumnSetHash: strings.Repeat("b", 64), FirstSeenLSN: "0/16B3A11"},
				{ColumnSetHash: strings.Repeat("c", 64)},
			}
		}
		return p
	}
	allocs := func(p Position) float64 {
		b := p.ToSDKPosition()
		return testing.AllocsPerRun(50, func() {
			if _, err := ParseAckPosition(b); err != nil {
				t.Fatal(err)
			}
		})
	}
	one, fifty := allocs(withTables(1)), allocs(withTables(50))
	if fifty != one {
		t.Fatalf("a 50-table history costs %v allocations, a 1-table history costs %v", fifty, one)
	}
}

// TestParseAckPosition_V6TakesTheScan is a regression test, not a fail-first
// one (docs/design-documents/20261130-compact-schema-history.md, "Effect on
// #483"): a version 6 position, with one short hash per table and no
// first_seen_lsn, is read by the scan and not by the full parse. A later change
// to the scanner's history shape must not send every ack of a version 6
// pipeline down the slow path unnoticed. Version 5 positions stay on the scan
// too, since a mixed-version fleet writes both.
func TestParseAckPosition_V6TakesTheScan(t *testing.T) {
	for name, p := range map[string]Position{
		"v6": {Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 1,
			SchemaHistory: SchemaHistories{"public.a": {{ColumnSetHash: "3f9a0c1d2b4e5f60"}}, "public.b": {{ColumnSetHash: "0123456789abcdef"}}}},
		"v5": {Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 1,
			SchemaHistory: SchemaHistories{"public.a": {{ColumnSetHash: strings.Repeat("a", 64), FirstSeenLSN: "0/16B3A10"}}}},
	} {
		t.Run(name, func(t *testing.T) {
			b := p.ToSDKPosition()
			got, ok := scanAckPosition(b)
			if !ok {
				t.Fatalf("the scan refused %s", b)
			}
			if want := p.ForAck(); got != want {
				t.Fatalf("the scan read %+v from %s, want %+v", got, b, want)
			}
		})
	}
	raw := []byte(`{"version":6,"type":2,"last_lsn":"0/1","schema_history":{"public.a":[{"hash":"3f9a0c1d2b4e5f60"}]}}`)
	if _, ok := scanAckPosition(raw); !ok {
		t.Fatalf("the scan refused the documented version 6 shape %s", raw)
	}
}

// TestParseAckPosition_PropertyWrittenPositionsTakeTheScan: every position
// the connector writes, snapshot positions aside, is read by the scan and not
// by the full parse, whatever it carries. This is what keeps a field added to
// Position from silently sending every ack down the slow path (the scan
// refuses a key it does not know), and the values it returns equal the full
// parse's.
func TestParseAckPosition_PropertyWrittenPositionsTakeTheScan(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPosition(t)
		p.Snapshots, p.CompositeSnapshots = nil, nil
		b := p.ToSDKPosition()
		got, ok := scanAckPosition(b)
		if !ok {
			t.Fatalf("the scan refused %s", b)
		}
		if want := p.ForAck(); got != want {
			t.Fatalf("the scan read %+v from %s, want %+v", got, b, want)
		}
	})
}

// TestParseAckPosition_ScanKnowsEveryField fills every field of Position but
// the snapshots and checks the scan accepts the result, so a field added to
// Position without a case in scanAckPosition fails here, by name.
func TestParseAckPosition_ScanKnowsEveryField(t *testing.T) {
	var p Position
	v := reflect.ValueOf(&p).Elem()
	for i := range v.NumField() {
		f, name := v.Field(i), v.Type().Field(i).Name
		switch f.Kind() {
		case reflect.String:
			f.SetString("0/16B3A10")
		case reflect.Int, reflect.Int32, reflect.Int64:
			f.SetInt(2)
		case reflect.Uint32, reflect.Uint64:
			f.SetUint(2)
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Map:
			switch name {
			case "Snapshots":
				continue
			case "PKConstraints":
				p.PKConstraints = map[string]uint32{"public.a": 16454}
			case "KeyColumns":
				p.KeyColumns = map[string][]string{"public.a": {"x", "y"}}
			case "CompositeSnapshots":
				continue // a snapshot position: the scan refuses it like Snapshots
			case "SchemaHistory":
				p.SchemaHistory = SchemaHistories{"public.a": {{ColumnSetHash: "ab", FirstSeenLSN: "0/1"}}}
			default:
				t.Fatalf("Position.%s has kind %v: teach this test, and scanAckPosition, about it", name, f.Kind())
			}
		default:
			t.Fatalf("Position.%s has kind %v: teach this test, and scanAckPosition, about it", name, f.Kind())
		}
	}
	b := p.ToSDKPosition()
	if _, ok := scanAckPosition(b); !ok {
		t.Fatalf("the scan refused a position with every field set: %s", b)
	}
}

// TestParseAckPosition_PropertyAgreesWithFullParse: for a position the
// connector writes, for the same bytes damaged in any of the ways a store or
// a middleware can, and for a schema_history of any shape, the two parses
// agree.
func TestParseAckPosition_PropertyAgreesWithFullParse(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPosition(t)
		b := []byte(p.ToSDKPosition())

		switch rapid.IntRange(0, 6).Draw(t, "damage") {
		case 0: // as written
		case 1: // truncated anywhere
			b = b[:rapid.IntRange(0, len(b)).Draw(t, "cut")]
		case 2: // one byte replaced
			b[rapid.IntRange(0, len(b)-1).Draw(t, "at")] = rapid.Byte().Draw(t, "byte")
		case 3: // one byte inserted
			at := rapid.IntRange(0, len(b)).Draw(t, "at")
			b = append(b[:at:at], append([]byte{rapid.Byte().Draw(t, "byte")}, b[at:]...)...)
		case 4: // a field given the wrong JSON type
			for _, f := range append([]string{"type", "tx_seq", "version", "timeline", "tx_xid", "slot_identity", "low_key_gap_checked", "key_change_delete", "snapshots"}, lsnFields...) {
				if rapid.Bool().Draw(t, "retype "+f) {
					b = retype(b, f, rapid.SampledFrom([]string{`1`, `"x"`, `true`, `null`, `[]`, `{}`, `-1`, `1.5`, `1e99`}).Draw(t, "value of "+f))
				}
			}
		case 5: // schema_history replaced by a document of any shape
			b = retype(b, "schema_history", genHistoryDoc(t))
		case 6: // an LSN field that does not parse
			b = retype(b, rapid.SampledFrom(lsnFields).Draw(t, "lsn field"),
				rapid.SampledFrom([]string{`""`, `"0/0"`, `"zz"`, `"1/"`, `"/1"`, `"0/GG"`, `"0/1/2"`, `"FFFFFFFF/FFFFFFFF"`, `"1/FFFFFFFFF"`}).Draw(t, "bad lsn"))
		}
		agreeWithFullParse(t, b)
	})
}

var lsnFields = []string{"last_lsn", "tx_commit_lsn"}

// retype puts value at key in the top-level object b, replacing the key if it
// is there and appending it otherwise. Bytes that are not an object are
// returned unchanged.
func retype(b []byte, key, value string) []byte {
	if !bytes.HasPrefix(b, []byte("{")) || !bytes.HasSuffix(b, []byte("}")) {
		return b
	}
	quoted := `"` + key + `":`
	if i := bytes.Index(b, []byte(quoted)); i >= 0 {
		j := i + len(quoted)
		end := j + valueEnd(b[j:])
		return append(append(b[:j:j], value...), b[end:]...)
	}
	sep := ","
	if len(b) == 2 {
		sep = ""
	}
	return append(append(b[:len(b)-1:len(b)-1], sep+quoted+value...), '}')
}

// valueEnd returns the length of the JSON value at the start of b, or all of
// b when it does not hold a whole value.
func valueEnd(b []byte) int {
	depth, inStr := 0, false
	for i := 0; i < len(b); i++ {
		c := b[i]
		switch {
		case inStr:
			switch c {
			case '\\':
				i++
			case '"':
				inStr = false
				if depth == 0 {
					return i + 1
				}
			}
		case c == '"':
			inStr = true
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			if depth == 0 {
				return i
			}
			depth--
			if depth == 0 {
				return i + 1
			}
		case c == ',' && depth == 0:
			return i
		}
	}
	return len(b)
}

// genHistoryDoc draws a schema_history value of any shape: the shape the
// connector writes, that shape with a wrong type at one level, and a few
// documents that do not look like it at all.
func genHistoryDoc(t *rapid.T) string {
	scalar := rapid.SampledFrom([]string{`1`, `"x"`, `true`, `null`, `1.5`, `[]`, `{}`})
	key := rapid.SampledFrom([]string{"hash", "first_seen_lsn", "HASH", "Hash", `hash`, "extra"})
	val := rapid.SampledFrom([]string{`"ab"`, `""`, `null`, `5`, `true`, `{}`, `[]`, `{"a":[1,{"b":null}]}`})
	version := func() string {
		n := rapid.IntRange(0, 3).Draw(t, "keys")
		parts := make([]string, n)
		for i := range parts {
			parts[i] = `"` + key.Draw(t, "key") + `":` + val.Draw(t, "val")
		}
		return `{` + strings.Join(parts, ",") + `}`
	}
	element := func() string {
		if rapid.IntRange(0, 9).Draw(t, "element kind") == 0 {
			return scalar.Draw(t, "odd element")
		}
		return version()
	}
	table := func() string {
		switch rapid.IntRange(0, 9).Draw(t, "table kind") {
		case 0:
			return scalar.Draw(t, "odd table")
		case 1:
			return `null`
		}
		n := rapid.IntRange(0, 3).Draw(t, "versions")
		parts := make([]string, n)
		for i := range parts {
			parts[i] = element()
		}
		return `[` + strings.Join(parts, ",") + `]`
	}
	if rapid.IntRange(0, 9).Draw(t, "doc kind") == 0 {
		return scalar.Draw(t, "odd doc")
	}
	n := rapid.IntRange(0, 4).Draw(t, "tables")
	parts := make([]string, n)
	for i := range parts {
		parts[i] = `"public.t` + string(rune('a'+i)) + `":` + table()
	}
	return `{` + strings.Join(parts, ",") + `}`
}
