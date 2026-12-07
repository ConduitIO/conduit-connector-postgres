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

package internal

import (
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// Invariant 3 (#508): on a server that cannot carry beacons the subscription
// holds an idle slot where it is: never past the last acked record or the
// slot's confirmed_flush_lsn at open, so the next start can prove the slot by
// the saved position. Without the hold the status update reports the
// server's WAL end, and the restart cannot tell that slot from one another
// client advanced.
func TestSubscription_IdleCap(t *testing.T) {
	is := is.New(t)
	const acked, walEnd = pglogrepl.LSN(100), pglogrepl.LSN(500)

	held := &Subscription{HoldIdleAdvance: true, ConfirmedFlushLSN: 80}
	is.Equal(held.idleCap(), pglogrepl.LSN(80))
	_, flush := reportedPositions(acked, acked, walEnd, 0, true, held.idleCap())
	is.Equal(flush, acked) // no idle advance past the acked record

	// Nothing acked yet (a fresh slot, or a resume before the first record):
	// the slot's own confirmed_flush_lsn, never below it (servers before
	// "Don't retreat slot's confirmed_flush LSN" move the slot back) and
	// never past it.
	held = &Subscription{HoldIdleAdvance: true, ConfirmedFlushLSN: 120}
	_, flush = reportedPositions(90, 90, walEnd, 0, true, held.idleCap())
	is.Equal(flush, pglogrepl.LSN(120))

	// The hold never lowers what was already reported.
	_, flush = reportedPositions(acked, acked, walEnd, 300, true, held.idleCap())
	is.Equal(flush, pglogrepl.LSN(300))

	// Without the hold and without beacons, the idle slot follows the WAL end
	// (a primary on Postgres 14+ caps it with its beacons instead).
	free := &Subscription{ConfirmedFlushLSN: 120}
	is.Equal(free.idleCap(), noCap)
	_, flush = reportedPositions(acked, acked, walEnd, 0, true, free.idleCap())
	is.Equal(flush, walEnd)
}
