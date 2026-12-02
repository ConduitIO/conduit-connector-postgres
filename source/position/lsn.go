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

import "github.com/jackc/pglogrepl"

// ParseLSN parses an LSN in PostgreSQL's text form, "X/Y" with X and Y in
// hexadecimal. It returns exactly what pglogrepl.ParseLSN returns, value and
// error, for every input.
//
// pglogrepl.ParseLSN is fmt.Sscanf("%X/%X"). Sscanf takes about a microsecond
// and several allocations, and the ack path parsed two LSNs per record with
// it (18 s of an 81 s Kafka parity profile). It also has quirks that are part
// of what a position can contain: it skips leading blanks before each number,
// accepts underscores and trailing text, and reads 16-digit halves.
//
// This parses only the form the connector itself writes (formatLSN and
// pglogrepl.LSN.String): one to eight hex digits, a slash, one to eight hex
// digits, and nothing else. For that form the value is
// upper<<32 | lower, which is what Sscanf computes. Anything else, malformed
// or merely unusual, is handed to pglogrepl.ParseLSN unchanged, so its result
// and its error are the library's by construction. The fast path answers "I
// am sure" or says nothing; it never decides that an input is invalid.
// FuzzParseLSN holds the two to each other.
func ParseLSN(s string) (pglogrepl.LSN, error) {
	lsn, ok := parseCanonicalLSN(s)
	// Invariant 2: an LSN the fast path does not recognise is parsed, or
	// refused, by the library, never read as zero.
	// guard: position-lsn-noncanonical-falls-back tests=^TestParseLSN_
	if !ok {
		return pglogrepl.ParseLSN(s)
	}
	return lsn, nil
}

// parseCanonicalLSN parses s when it is one to eight hex digits, '/', and one
// to eight hex digits, with nothing before, between or after. ok is false
// otherwise and lsn is then meaningless.
func parseCanonicalLSN(s string) (lsn pglogrepl.LSN, ok bool) {
	var halves [2]uint64
	h, digits := 0, 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c == '/' && h == 0 && digits > 0:
			h, digits = 1, 0
			continue
		default:
			return 0, false
		}
		digits++
		if digits > 8 {
			return 0, false
		}
		halves[h] = halves[h]<<4 | uint64(d)
	}
	if h != 1 || digits == 0 {
		return 0, false
	}
	return pglogrepl.LSN(halves[0]<<32 | halves[1]), true
}
