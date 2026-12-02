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
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"pgregory.net/rapid"
)

// lsnInputs are the inputs where a hand-written parser is most likely to
// differ from fmt.Sscanf("%X/%X"): blanks, signs, underscores, base prefixes,
// halves of nine to seventeen digits, trailing text, a second slash, case,
// Unicode space and the empty string.
var lsnInputs = []string{
	"", "/", "0/0", "0/1", "1/0", "16/B374D848", "0/16B3A10", "FFFFFFFF/FFFFFFFF", "ffffffff/ffffffff",
	"aBcDeF/012345", "00000000/00000000", "0000000001/1", "1/0000000001", "123456789/1", "1/123456789",
	"ffffffffffffffff/0", "10000000000000000/0", "0/ffffffffffffffff", "0/10000000000000000",
	" 1/2", "1/ 2", "1 /2", "1/2 ", "1/2\n", "\n1/2", "1/\n2", "\t1/2", " 1/2", " 1/2", "1/ 2",
	"+1/2", "1/+2", "-1/2", "1/-2", "1_0/2", "1/2_0", "_1/2", "1/_2", "0x1/2", "1/0x2", "0X1/2",
	"1/2x", "1/2/3", "1/2 garbage", "1//2", "//", "1/", "/1", "g/1", "1/g", "1-2", "1:2", "1\\2",
	"１/２", "1/2\x00", "\x001/2", "0/G", "ʼ0/1",
}

// TestParseLSN_MatchesLibrary: the value and the error agree with
// pglogrepl.ParseLSN on every unusual input above. (The error text is the
// library's: everything but the canonical form is handed to it.)
func TestParseLSN_MatchesLibrary(t *testing.T) {
	for _, in := range lsnInputs {
		assertLSNAgrees(t, in)
	}
}

type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
}

func assertLSNAgrees(t fataler, in string) {
	t.Helper()
	got, gotErr := ParseLSN(in)
	want, wantErr := pglogrepl.ParseLSN(in)
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("ParseLSN(%q) error = %v, library error = %v", in, gotErr, wantErr)
	}
	if gotErr != nil {
		if gotErr.Error() != wantErr.Error() {
			t.Fatalf("ParseLSN(%q) error text = %q, library = %q", in, gotErr, wantErr)
		}
		return
	}
	if got != want {
		t.Fatalf("ParseLSN(%q) = %#x, library = %#x", in, uint64(got), uint64(want))
	}
}

// TestParseLSN_RefusesWhatTheLibraryRefuses pins the refusals themselves, so
// a parser that said "0, nil" for garbage would fail here and not only as a
// difference from the library. It is the test that kills the removal of the
// fallback guard in ParseLSN.
func TestParseLSN_RefusesWhatTheLibraryRefuses(t *testing.T) {
	for _, in := range []string{"", "/", "1/", "/1", "g/1", "1/g", "1-2", "1\n/2", "0x1/2", "-1/2"} {
		if _, err := ParseLSN(in); err == nil {
			t.Errorf("ParseLSN(%q) succeeded, want an error", in)
		}
	}
}

// TestParseLSN_UnusualButValidIsKept: forms Sscanf accepts that the fast path
// does not recognise keep the library's value (a fast path that refused them,
// or read them as zero, would be a regression for a position a hand edit or
// an older writer made). The wanted values are the ones written out here, not
// only the library's.
func TestParseLSN_UnusualButValidIsKept(t *testing.T) {
	for in, want := range map[string]uint64{
		" 1/2":                0x1_0000_0002,
		"1/ 2":                0x1_0000_0002,
		"1/2x":                0x1_0000_0002,
		"1/2/3":               0x1_0000_0002,
		"0/ffffffffffffffff":  0xffffffffffffffff,
		"0000000001/0000000A": 0x1_0000_000A,
	} {
		got, err := ParseLSN(in)
		if err != nil || uint64(got) != want {
			t.Errorf("ParseLSN(%q) = %#x, %v; want %#x", in, uint64(got), err, want)
		}
		assertLSNAgrees(t, in)
	}
}

// TestParseLSN_PropertyRoundTrip: every LSN, written as the connector writes
// it, parses back to itself, the way the library parses it, and takes the
// fast path.
func TestParseLSN_PropertyRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		lsn := pglogrepl.LSN(rapid.Uint64().Draw(t, "lsn"))
		for _, s := range []string{lsn.String(), strings.ToLower(lsn.String())} {
			got, err := ParseLSN(s)
			if err != nil || got != lsn {
				t.Fatalf("ParseLSN(%q) = %#x, %v; want %#x", s, uint64(got), err, uint64(lsn))
			}
			if _, ok := parseCanonicalLSN(s); !ok {
				t.Fatalf("%q is not on the fast path", s)
			}
		}
	})
}

// TestParseLSN_PropertyAgreesWithLibrary: strings drawn from the alphabet
// where the two parsers could differ agree on value and on whether it is an
// error.
func TestParseLSN_PropertyAgreesWithLibrary(t *testing.T) {
	alphabet := []rune("0123456789abcdefABCDEFgG/ \t\n_+-xX.  １")
	rapid.Check(t, func(t *rapid.T) {
		in := string(rapid.SliceOfN(rapid.SampledFrom(alphabet), 0, 40).Draw(t, "input"))
		assertLSNAgrees(t, in)
	})
}

// FuzzParseLSN is a differential fuzz of ParseLSN against pglogrepl.ParseLSN
// over arbitrary bytes: same value, same error text, and no panic. Seeds run
// in the normal `go test`.
func FuzzParseLSN(f *testing.F) {
	for _, s := range lsnInputs {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		assertLSNAgrees(t, in)
		// The fast path, where it answers, agrees with the library too.
		if got, ok := parseCanonicalLSN(in); ok {
			if want, err := pglogrepl.ParseLSN(in); err != nil || got != want {
				t.Fatalf("fast path %q = %#x, library = %#x, %v", in, uint64(got), uint64(want), err)
			}
		}
	})
}

// BenchmarkParseLSN compares the library's Sscanf parse with this one on the
// two LSNs of a CDC position.
func BenchmarkParseLSN(b *testing.B) {
	in := []string{"0/16B3A10", "16/B374D848"}
	b.Run("pglogrepl.ParseLSN", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if _, err := pglogrepl.ParseLSN(in[i&1]); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("position.ParseLSN", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if _, err := ParseLSN(in[i&1]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
