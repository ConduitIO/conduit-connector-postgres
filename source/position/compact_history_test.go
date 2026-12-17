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
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// fixtureTable is the table name the size test in ConduitIO/conduit#3448
// (TestSource_AckBacklogPostgresPositionGrowth) uses: 38 characters.
func fixtureTable(i int) string {
	return fmt.Sprintf("public.some_reasonably_named_table_%03d", i)
}

// fixturePosition builds a version 6 position over n tables with the #3448
// fixture's names, as RecordSchemaVersion writes it.
func fixturePosition(n int) Position {
	p := Position{Type: TypeCDC, LastLSN: "1A/2B3C4D5E"}
	for i := range n {
		shape := cols(ci("id", 23, -1), ci(fmt.Sprintf("col_%d", i), 25, -1))
		p.RecordSchemaVersion(fixtureTable(i), ShortHashColumnSet(shape))
	}
	return p
}

// Test_ToSDKPosition_V6Format pins the version 6 format: exactly one entry per
// table, a 16-character hash, no first_seen_lsn, and the byte sizes the design
// predicts (docs/design-documents/20261130-compact-schema-history.md,
// "Predicted sizes"; version 5 was 216, 1,566, 7,566 and 30,066 bytes for the
// same fixture).
func Test_ToSDKPosition_V6Format(t *testing.T) {
	for _, tt := range []struct {
		tables, bytes int
	}{
		{1, 137}, {10, 776}, {50, 3616}, {200, 14266},
	} {
		t.Run(fmt.Sprintf("%d tables", tt.tables), func(t *testing.T) {
			is := is.New(t)
			raw := fixturePosition(tt.tables).ToSDKPosition()

			var generic struct {
				Version int                          `json:"version"`
				History map[string][]json.RawMessage `json:"schema_history"`
			}
			is.NoErr(json.Unmarshal(raw, &generic))
			is.Equal(generic.Version, CurrentPositionVersion)
			is.Equal(len(generic.History), tt.tables)
			for table, entries := range generic.History {
				is.Equal(len(entries), 1) // one entry per table
				var e map[string]string
				is.NoErr(json.Unmarshal(entries[0], &e))
				is.Equal(len(e), 1) // hash only
				is.Equal(len(e["hash"]), ShortHashLen)
				_, hasLSN := e["first_seen_lsn"]
				is.True(!hasLSN)
				_ = table
			}
			is.Equal(len(raw), tt.bytes)
		})
	}
}

// Test_Golden_V0231_Resume reads positions written by the v0.23.1 release
// (testdata/v0.23.1-*.json, produced by running that tag's handler) the way a
// version 6 build resumes from them: normalized to one entry per table, with
// the first-seen LSNs moved out of the position and the last entry kept.
func Test_Golden_V0231_Resume(t *testing.T) {
	is := is.New(t)

	raw, err := os.ReadFile("testdata/v0.23.1-cdc-three-shapes.json")
	is.NoErr(err)
	p, err := ParseSDKPosition(raw)
	is.NoErr(err)
	is.Equal(p.Version, 5)
	is.Equal(len(p.SchemaHistory["public.orders"]), 3)

	normalized, firstSeen, trimmed := NormalizeSchemaHistory(p.SchemaHistory)
	is.Equal(trimmed, 2)
	is.Equal(normalized["public.orders"], []SchemaVersion{{ColumnSetHash: p.SchemaHistory["public.orders"][2].ColumnSetHash}})
	is.Equal(firstSeen["public.orders"], "0/1A2B3E40") // the LAST entry's LSN
	is.Equal(firstSeen["public.users"], "0/1A2B3C80")

	// The long hash is still read: the last entry matches the shape it
	// recorded, the earlier shapes do not.
	last := normalized["public.orders"][0]
	is.True(last.Matches(cols(ci("id", 23, -1), ci("customer", 25, -1), ci("total", 1700, 655368))))
	is.True(!last.Matches(cols(ci("id", 23, -1), ci("customer", 25, -1), ci("total", 1700, 655366))))
}

var genColumnIdentity = rapid.Custom(func(t *rapid.T) ColumnIdentity {
	return ColumnIdentity{
		Name:         rapid.StringN(0, 12, -1).Draw(t, "name"),
		DataType:     rapid.Uint32Range(0, 4000).Draw(t, "type"),
		TypeModifier: rapid.Int32Range(-1, 70000).Draw(t, "typmod"),
	}
})

var genColumnSet = rapid.SliceOfN(genColumnIdentity, 0, 6)

// TestProperty_SchemaVersionMatches pins SchemaVersion.Matches: for arbitrary
// column sets and each stored form, it is true exactly when the stored hash is
// that column set's hash in that form, and never true for anything else.
//
// The garbage generator is built to fail a prefix or case-folding comparison:
// it includes the empty string, every truncated prefix of the real short and
// long hashes, the long hash with its first 16 characters replaced, upper-case
// hex, and the hashes of another column set. Random hex would not hit these
// (invariant 6: a wrong "match" reads a changed shape as unchanged).
func TestProperty_SchemaVersionMatches(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cs := genColumnSet.Draw(t, "columns")
		other := genColumnSet.Draw(t, "other columns")
		short, long, legacy := ShortHashColumnSet(cs), HashColumnSet(cs), legacyHashColumnSet(cs)
		otherShort, otherLong, otherLegacy := ShortHashColumnSet(other), HashColumnSet(other), legacyHashColumnSet(other)
		sameShape := HashColumnSet(cs) == HashColumnSet(other)

		// The three forms of the same shape match.
		if !(SchemaVersion{ColumnSetHash: short}).Matches(cs) {
			t.Fatalf("short hash of the shape does not match")
		}
		if !(SchemaVersion{ColumnSetHash: long}).Matches(cs) {
			t.Fatalf("long hash of the shape does not match")
		}
		if MatchesLegacyHash(cs, legacy) != (SchemaVersion{ColumnSetHash: legacy}).Matches(cs) {
			t.Fatalf("legacy route disagrees with MatchesLegacyHash")
		}

		// Another shape's hashes match only when it is the same shape (the
		// hash is injective, so equal hashes mean equal canonical sets).
		for name, h := range map[string]string{"short": otherShort, "long": otherLong} {
			if (SchemaVersion{ColumnSetHash: h}).Matches(cs) != sameShape {
				t.Fatalf("other shape's %s hash: Matches = %v, same shape = %v", name, !sameShape, sameShape)
			}
		}
		if !sameShape && (SchemaVersion{ColumnSetHash: otherLegacy}).Matches(cs) && otherLegacy != legacy {
			t.Fatalf("another shape's legacy hash matched")
		}

		garbage := []string{
			"",
			strings.ToUpper(short), strings.ToUpper(long),
			strings.Repeat("0", 16) + long[16:],
			long + "0", long[:63] + "z", short + short, short + strings.Repeat("0", 48),
			long[:32], long[16:32], long[:15] + "g",
		}
		for n := 1; n < len(long); n++ {
			if n == ShortHashLen {
				continue // the exact short form is a match, tested above
			}
			garbage = append(garbage, long[:n])
		}
		for n := 1; n < len(short); n++ {
			garbage = append(garbage, short[:n])
		}
		garbage = append(garbage, rapid.StringMatching(`[0-9a-f]{0,70}`).Draw(t, "random hex"))
		garbage = append(garbage, rapid.String().Draw(t, "random string"))

		for _, g := range garbage {
			want := g == short || g == long || g == legacy
			if got := (SchemaVersion{ColumnSetHash: g}).Matches(cs); got != want {
				t.Fatalf("Matches(%q) = %v, want %v (short %q long %q)", g, got, want, short, long)
			}
		}
	})
}

// TestProperty_V6RoundTripAndOrdering: a version 6 history survives
// serialization byte-for-byte as a value, recording N shapes in any order leaves
// exactly the last one, and the position size does not depend on how many
// shapes a table went through (monotonic in the number of tables only).
func TestProperty_V6RoundTripAndOrdering(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		tables := rapid.SliceOfNDistinct(rapid.StringN(1, 20, -1), 1, 6, rapid.ID[string]).Draw(t, "tables")
		p := Position{Type: TypeCDC, LastLSN: "0/16B3748"}
		last := map[string]string{}
		for _, table := range tables {
			for range rapid.IntRange(1, 15).Draw(t, "shapes") {
				h := ShortHashColumnSet(genColumnSet.Draw(t, "shape"))
				p.RecordSchemaVersion(table, h)
				last[table] = h
			}
		}
		sizeFirst := len(p.ToSDKPosition())

		parsed, err := ParseSDKPosition(p.ToSDKPosition())
		if err != nil {
			t.Fatal(err)
		}
		for _, table := range tables {
			got := parsed.SchemaHistory[table]
			if len(got) != 1 || got[0].ColumnSetHash != last[table] || got[0].FirstSeenLSN != "" {
				t.Fatalf("table %q: read back %+v, want one entry %q", table, got, last[table])
			}
		}

		// More shapes for the same tables do not change the size: hashes have a
		// fixed length and there is one entry per table.
		for _, table := range tables {
			p.RecordSchemaVersion(table, ShortHashColumnSet(genColumnSet.Draw(t, "more")))
		}
		if got := len(p.ToSDKPosition()); got != sizeFirst {
			t.Fatalf("size changed with more shapes: %d -> %d", sizeFirst, got)
		}
	})
}

// TestProperty_OldToNewReading: any version 1 to 5 history, as an older build
// wrote it (up to ten long entries with LSNs, some "0/0", some absent), is read
// by the version 6 resume as its LAST entry alone, with no LSN in the entry, the
// LSN returned for memory only when real, and the input untouched.
func TestProperty_OldToNewReading(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := SchemaHistories{}
		for _, table := range rapid.SliceOfNDistinct(rapid.StringN(1, 20, -1), 1, 5, rapid.ID[string]).Draw(t, "tables") {
			for range rapid.IntRange(1, 10).Draw(t, "versions") {
				in[table] = append(in[table], SchemaVersion{
					ColumnSetHash: HashColumnSet(genColumnSet.Draw(t, "shape")),
					FirstSeenLSN:  rapid.SampledFrom([]string{"", "0/0", "0/16B3748", "1A/2B3C4D5E"}).Draw(t, "lsn"),
				})
			}
		}
		before, _ := json.Marshal(in)

		out, firstSeen, _ := NormalizeSchemaHistory(in)

		for table, versions := range in {
			last := versions[len(versions)-1]
			got := out[table]
			if len(got) != 1 || got[0].ColumnSetHash != last.ColumnSetHash || got[0].FirstSeenLSN != "" {
				t.Fatalf("table %q: normalized to %+v, want only the last entry %+v without its LSN", table, got, last)
			}
			wantLSN := last.FirstSeenLSN
			if wantLSN == "0/0" {
				wantLSN = ""
			}
			if firstSeen[table] != wantLSN {
				t.Fatalf("table %q: first-seen LSN %q, want %q", table, firstSeen[table], wantLSN)
			}
		}
		after, _ := json.Marshal(in)
		if string(before) != string(after) {
			t.Fatalf("NormalizeSchemaHistory modified its input")
		}
	})
}
