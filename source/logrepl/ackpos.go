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

package logrepl

import (
	"sync"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/jackc/pglogrepl"
)

// This file carries a CDC record's already-parsed position from the
// subscription goroutine, which serialized it, to CDCIterator.Ack on the
// engine goroutine, which needs it back (#473).
//
// Ack is called once per record and did nothing with the position but
// json.Unmarshal it into a position.Position with fifteen fields and two
// nested maps, to read five scalars out of it. In the 40,000 ops/s CDC
// profile that was 4.9% of process CPU spent re-deriving a value the source
// goroutine had in hand moments earlier.
//
// The parsed value cannot ride on the record: opencdc.Record carries the
// position as bytes and sdk.Source.Ack receives those bytes and nothing else.
// So it rides beside the record, in this side table, keyed on the exact bytes
// that were emitted.
//
// Nothing about the wire format changes. ToSDKPosition still produces the same
// bytes, they are still what the engine checkpoints, and a miss here parses
// them exactly as before — so there is no serialized-format change, no
// version bump and no migration.
//
// Correctness. Handing Ack the wrong position would move the slot's
// confirmed_flush_lsn to a point the connector has not actually reached, which
// is invariant 2 (positions are monotonic and crash-safe) and, through the
// drift-marker arming, invariant 6. Therefore:
//
//   - The key is the complete position bytes, not a hash and not a prefix. Two
//     different positions cannot share a key, so a hit needs no verification.
//   - An entry is dropped when it is read, so the table holds only positions
//     that have been emitted and not yet acked.
//   - Memory is bounded by an entry count, and the oldest entries are dropped
//     when it is reached. An evicted (or never-stored) position simply takes
//     the parse path.
//   - A miss is not a failure: every caller falls back to
//     position.ParseSDKPosition, which is the pre-#473 behaviour in full,
//     including its errors. An engine or middleware that re-marshals the
//     position (the case samePosition exists for) misses on every record and
//     behaves exactly as before.
//   - The stored value deliberately omits SchemaHistory: positionAt shares
//     basePosition's live history map, which the subscription goroutine
//     mutates, so storing it would both race with that goroutine and let an
//     ack compare against a history newer than the one its own bytes carry.
//     See ackPositions.put and CDCIterator.Ack for the pending-marker rule
//     that keeps the omission invisible.

// ackPositionCacheEntries bounds the side table. Acks lag emission by the
// pipeline's in-flight window, so this is sized well above any batch size;
// past it the oldest entries are dropped and their acks parse. At roughly
// 350 bytes per entry (the position bytes plus the stored struct) the table
// costs about 1.4 MiB when full.
const ackPositionCacheEntries = 4096

// ackPositions maps the exact bytes of an emitted CDC position to the position
// the handler built it from. It is written on the subscription goroutine and
// read on the engine goroutine, so every access takes the mutex; an
// uncontended lock per record is what it costs to not re-parse one.
type ackPositions struct {
	mu sync.Mutex
	m  map[string]ackPosition
	// order holds the keys in insertion order, oldest first, so a full table
	// drops the oldest rather than growing or refusing. Entries read by take
	// are left in here and skipped when they come up for eviction.
	order []string
}

// ackPosition is what Ack needs from a position, as the handler already had
// it. SchemaHistory is deliberately absent — see the file comment.
type ackPosition struct {
	pos position.Position
	lsn pglogrepl.LSN
	// commit is the parsed TxCommitLSN, 0 when the position carries none.
	commit pglogrepl.LSN
}

func newAckPositions() *ackPositions {
	return &ackPositions{m: make(map[string]ackPosition)}
}

// put remembers that sdkPos is the serialization of pos, with lsn and commit
// already parsed out of it.
//
// pos must not share mutable state with anything the subscription goroutine
// writes afterwards: put strips SchemaHistory for that reason, and the
// remaining fields are scalars. Snapshots is nil on every CDC position.
func (a *ackPositions) put(sdkPos opencdc.Position, pos position.Position, lsn, commit pglogrepl.LSN) {
	if a == nil || len(sdkPos) == 0 {
		return
	}
	// Stamped, because the bytes carry the current format version and parsing
	// them back yields it; the value ToSDKPosition was called on does not (it
	// stamps a copy). TestAckPositions_MemoMatchesParse pins the two together,
	// and found exactly this difference.
	pos = pos.Stamped()

	// The position the engine will ack is the one that was emitted; the stored
	// copy is only ever read back by key, so the history it does not carry
	// cannot be read as "this position has no history" by anything but a
	// caller that opted into that (CDCIterator.Ack).
	pos.SchemaHistory = nil

	key := string(sdkPos)

	a.mu.Lock()
	defer a.mu.Unlock()

	if _, exists := a.m[key]; !exists {
		a.evictLocked()
		a.order = append(a.order, key)
	}
	a.m[key] = ackPosition{pos: pos, lsn: lsn, commit: commit}
}

// evictLocked makes room for one new entry.
//
// The bound is on order, not on the map: a key taken by take is removed from
// the map but stays in order until it is evicted, so bounding the map alone
// would let order grow without limit under an ack pattern that is not
// first-in-first-out (take the newest repeatedly and the map stays small
// forever while order never shrinks). Bounding order bounds both, and the
// reslice below lets append reallocate the backing array periodically rather
// than retaining every key ever stored.
func (a *ackPositions) evictLocked() {
	for len(a.order) >= ackPositionCacheEntries {
		oldest := a.order[0]
		a.order = a.order[1:]
		delete(a.m, oldest)
	}
}

// take returns the position stored for sdkPos and removes it, or reports false
// when there is none. A false return means the caller must parse sdkPos; it is
// never a reason to ack anything.
func (a *ackPositions) take(sdkPos opencdc.Position) (ackPosition, bool) {
	if a == nil || len(sdkPos) == 0 {
		return ackPosition{}, false
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	// Go looks this up without allocating a string for the conversion.
	e, ok := a.m[string(sdkPos)]
	if !ok {
		return ackPosition{}, false
	}
	delete(a.m, string(sdkPos))
	return e, true
}

// len reports how many positions are emitted and not yet acked. Tests only.
func (a *ackPositions) len() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.m)
}
