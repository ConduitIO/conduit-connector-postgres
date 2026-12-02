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
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// DBZ-3 Area 2, step 2: durable per-table schema history.
//
// Step 1 detects drift by diffing successive RelationMessages held in an
// in-memory cache. That cache is empty on every process start, so a restart
// resets the connector's idea of "what this table looked like" — a DDL applied
// while the connector was down is invisible, and the first RelationMessage
// after the restart is accepted as ground truth with nothing to compare it to.
//
// This carries a small record of each table's last observed shape in the
// position itself, so continuity survives restarts the same way snapshot and
// CDC positions do. It deliberately introduces NO new storage backend: invariant 5
// (state and checkpoint writes are atomic) is satisfied by riding in the
// existing position payload rather than by inventing a second thing to keep
// crash-consistent.

// SchemaVersion is one observed shape of one table.
//
// It stores a hash rather than the full column set on purpose: the position is
// checkpointed constantly, and carrying every column name and type would bloat
// it. The hash answers the only question this needs to answer across a restart:
// "is the shape I am seeing now the same one I last saw?"
//
// Position version 6 and later write the short form (ShortHashColumnSet) and
// never FirstSeenLSN. Versions 1 to 5 wrote the long form and, usually, the LSN
// where the shape was first seen; both are still read (see Matches and
// NormalizeSchemaHistory).
type SchemaVersion struct {
	// ColumnSetHash identifies the shape: ShortHashColumnSet when written by
	// position version 6 or later, HashColumnSet (or the pre-#408 legacy form)
	// when written by an older build. Compare with Matches, never with ==.
	ColumnSetHash string `json:"hash"`
	// FirstSeenLSN is the LSN at which this shape was first observed. It is
	// read from positions written by versions 1 to 5 and never written by
	// version 6: the writer guarantees it is empty (RecordSchemaVersion,
	// NormalizeSchemaHistory), so it costs no bytes per position. The handler
	// keeps the value in memory for the drift-halt message.
	FirstSeenLSN string `json:"first_seen_lsn,omitempty"`
}

// SchemaHistories maps a table identity to its recorded shapes, oldest first.
// The last element is the most recently observed shape. A version 6 writer keeps
// exactly one element per table; positions written by versions 1 to 5 can hold
// up to ten, and only the last is ever read.
type SchemaHistories map[string][]SchemaVersion

// HashColumnSet produces a stable identifier for a set of columns.
//
// Stability matters more than it looks: the hash is compared against one
// computed by a DIFFERENT PROCESS on the other side of a restart, possibly by a
// different build. So the columns are put in a canonical order before hashing.
//
// The hash input must also be injective: two different column sets must never
// produce the same input. A quoted Postgres identifier may contain any byte
// except NUL, so no separator byte is safe to join names with; an earlier
// encoding joined fields with 0x1f and records with 0x1e and was ambiguous for
// a column named like "a<0x1f>25<0x1f>-1<0x1e>b" (it equalled the two columns
// "a" and "b"), which made a real schema change classify as no change. Each
// record is therefore written self-delimiting: a uvarint name length, the name
// bytes, then the data type (uvarint) and type modifier (zigzag varint).
// Concatenated self-delimiting records parse back to exactly one sequence, and
// the canonical order makes that sequence a function of the set.
//
// The identity triple (name, dataType, typeModifier) is deliberately the same
// one the RelationMessage diff uses. If the two disagreed, a shape could pass
// the hash comparison while the diff reported drift, or vice versa.
//
// The old separator-joined form is not in any release tag; positions written by
// main builds before #408 hold the old form. MatchesLegacyHash verifies those.
func HashColumnSet(cols []ColumnIdentity) string {
	sorted := slices.Clone(cols)
	slices.SortFunc(sorted, func(a, b ColumnIdentity) int {
		return cmp.Or(
			strings.Compare(a.Name, b.Name),
			cmp.Compare(a.DataType, b.DataType),
			cmp.Compare(a.TypeModifier, b.TypeModifier),
		)
	})

	var buf []byte
	for _, c := range sorted {
		buf = binary.AppendUvarint(buf, uint64(len(c.Name)))
		buf = append(buf, c.Name...)
		buf = binary.AppendUvarint(buf, uint64(c.DataType))
		buf = binary.AppendVarint(buf, int64(c.TypeModifier))
	}
	sum := sha256.Sum256(buf)

	return hex.EncodeToString(sum[:])
}

// zeroLSN is the "first seen" placeholder builds before #335 wrote: the LSN of
// a RelationMessage, which is always 0. It is no LSN at all.
const zeroLSN = "0/0"

// ShortHashLen is the length in hex characters of the hash a version 6 position
// stores: the first 64 bits of HashColumnSet's SHA-256.
const ShortHashLen = 16

// longHashLen is the length of HashColumnSet's hex output (SHA-256).
const longHashLen = 64

// ShortHashColumnSet is the form of the shape hash a version 6 position
// stores: the first ShortHashLen characters of HashColumnSet. The hash input,
// canonical order and injective encoding are HashColumnSet's; only the stored
// form is shorter.
//
// 64 bits detects accidental change (a chance of about 2^-64 per DDL that a
// different shape shares the prefix). Producing a collision on purpose takes
// DDL rights on the source table, and a role with them can already change the
// data the connector reads
// (docs/design-documents/20261130-compact-schema-history.md, "Truncation").
func ShortHashColumnSet(cols []ColumnIdentity) string {
	return HashColumnSet(cols)[:ShortHashLen]
}

// legacyHashColumnSet is the hash input HashColumnSet used before #408: records
// "name US type US typmod" sorted as strings and joined with RS. It is ambiguous
// when a name contains US or RS, so it exists ONLY to verify hashes already
// stored in positions by main builds (see MatchesLegacyHash); never write it.
//
// No release tag contains it, so it can be deleted once no position written by
// a main build before #408 can still be resumed, i.e. after the first
// connector release cut from a main that includes #408 has been out for a
// deprecation period (two minor versions, per the repo's policy).
func legacyHashColumnSet(cols []ColumnIdentity) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, fmt.Sprintf("%s\x1f%d\x1f%d", c.Name, c.DataType, c.TypeModifier))
	}
	slices.Sort(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x1e")))
	return hex.EncodeToString(sum[:])
}

// MatchesLegacyHash reports whether hash, read from a stored position, is the
// old-form hash of cols. It lets a position written before #408 be resumed
// without reading the unchanged shape as drift.
//
// A match is accepted only when no name in cols contains the old separator
// bytes (0x1f, 0x1e). Then the old input for cols parses unambiguously, so an
// equal hash means the recorded shape was cols. Residual limit: the recorded
// shape is not visible, only its hash, so a recorded shape whose names did
// contain those bytes and imitated cols (the very collision #408 fixes) cannot
// be told apart. That needs such a name to have existed in a main-build
// position, and applies once, at the first restart after upgrading.
//
// It refuses names that contain a separator byte and then compares by
// equality. Only the refusal is a guard: without it an ambiguous legacy input
// could vouch for a shape it does not identify.
func MatchesLegacyHash(cols []ColumnIdentity, hash string) bool {
	for _, c := range cols {
		// Invariant 6: a name holding an old separator byte makes the legacy
		// hash ambiguous, so it must read as "no match" (and so as drift), never
		// as an unchanged shape.
		// guard: position-legacy-hash-refuses-separator-names tests=^Test_MatchesLegacyHash$
		if strings.ContainsAny(c.Name, "\x1f\x1e") {
			return false
		}
	}
	return legacyHashColumnSet(cols) == hash
}

// Matches reports whether v records the shape cols, whichever position version
// wrote it. It routes on the length of the stored hash:
//
//   - ShortHashLen characters (version 6): equal to ShortHashColumnSet(cols).
//   - 64 characters (versions 1 to 5): equal to HashColumnSet(cols), or the
//     pre-#408 form MatchesLegacyHash verifies.
//   - anything else: no match.
//
// Invariant 6 holds by construction: every route compares by exact string
// equality (or MatchesLegacyHash, which does) and returns false otherwise.
// There is no prefix, case-insensitive or partial comparison, so a stored value
// that is not exactly the hash of cols in one of the three forms cannot match.
// That includes the 16-character prefix of cols' long hash sitting in a
// 64-character slot, and a long hash where a short one is expected. A false
// result is read as drift, which halts under every policy, so a wrong "no" is
// safe and a wrong "yes" is not; the property test
// TestProperty_SchemaVersionMatches pins that no input makes it say "yes"
// wrongly. There is no refusal branch here to mark as a guard.
func (v SchemaVersion) Matches(cols []ColumnIdentity) bool {
	switch len(v.ColumnSetHash) {
	case ShortHashLen:
		return v.ColumnSetHash == ShortHashColumnSet(cols)
	case longHashLen:
		return v.ColumnSetHash == HashColumnSet(cols) || MatchesLegacyHash(cols, v.ColumnSetHash)
	default:
		return false
	}
}

// IsShort reports whether v is stored in the version 6 short form.
func (v SchemaVersion) IsShort() bool {
	return len(v.ColumnSetHash) == ShortHashLen
}

// ColumnIdentity is the subset of a column that defines a table's shape.
// Mirrors the identity the logrepl RelationMessage diff uses; kept here so the
// position package does not depend on pglogrepl.
type ColumnIdentity struct {
	Name         string
	DataType     uint32
	TypeModifier int32
}

// LastSchemaVersion returns the most recently observed shape for a table, and
// whether any is recorded.
func (p *Position) LastSchemaVersion(table string) (SchemaVersion, bool) {
	versions := p.SchemaHistory[table]
	if len(versions) == 0 {
		return SchemaVersion{}, false
	}

	return versions[len(versions)-1], true
}

// RecordSchemaVersion records hash as the current shape of a table, replacing
// whatever was recorded before: a version 6 position keeps one entry per table.
// hash must be ShortHashColumnSet of the shape.
//
// The entry is replaced whole, so a FirstSeenLSN carried in from a version 5
// position does not survive. Re-observing the current shape in its current form
// is a no-op: a RelationMessage is re-sent for reasons other than DDL (after a
// reconnect, or when a new subscriber attaches), and rewriting on every sighting
// would be wasted work on the hot path.
//
// It returns true if the table's entry changed.
func (p *Position) RecordSchemaVersion(table, hash string) bool {
	if p.SchemaHistory == nil {
		p.SchemaHistory = make(SchemaHistories)
	}

	if versions := p.SchemaHistory[table]; len(versions) == 1 &&
		versions[0].ColumnSetHash == hash && versions[0].FirstSeenLSN == "" {
		return false
	}

	p.SchemaHistory[table] = []SchemaVersion{{ColumnSetHash: hash}}

	return true
}

// NormalizeSchemaHistory returns a copy of h for a version 6 writer to resume
// from, and the first-seen LSNs the copy dropped. h itself is not modified.
//
// Each table is trimmed to its LAST entry, the only one anything reads, and that
// entry's FirstSeenLSN is cleared and returned in firstSeen. It must keep the
// last entry: keeping any other would let a table reverted to an older shape
// while the connector was down match that entry and pass as unchanged, a silent
// accept (invariant 6). The hash form is not touched; a long hash stays long
// until the table's shape is seen again, because the short form needs the
// column set.
//
// A "0/0" LSN, which builds before #335 wrote, is no LSN at all and is not
// returned, so no message says "first seen at LSN 0/0". Entries with an empty
// list are dropped. trimmed counts the entries removed, for the debug log.
func NormalizeSchemaHistory(h SchemaHistories) (normalized SchemaHistories, firstSeen map[string]string, trimmed int) {
	if len(h) == 0 {
		return h, nil, 0
	}

	normalized = make(SchemaHistories, len(h))
	firstSeen = make(map[string]string)
	for table, versions := range h {
		if len(versions) == 0 {
			continue
		}
		last := versions[len(versions)-1]
		trimmed += len(versions) - 1
		if last.FirstSeenLSN != "" && last.FirstSeenLSN != zeroLSN {
			firstSeen[table] = last.FirstSeenLSN
		}
		normalized[table] = []SchemaVersion{{ColumnSetHash: last.ColumnSetHash}}
	}

	return normalized, firstSeen, trimmed
}
