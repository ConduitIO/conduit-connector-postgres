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

package postgres

import (
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

// startPositionLostScenario runs the first start of a source (announced with
// LifecycleOnCreated), reads one change without acking it, stops, and has
// someone drop the slot. Another change follows. The source then has no
// saved position: Conduit saves one only on an ack.
func startPositionLostScenario(t *testing.T, extra ...string) (*slotOwnerSource, *pgx.Conn, string) {
	t.Helper()
	is := is.New(t)
	ctx := test.Context(t)
	asConduitRestart(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg", extra...)
	is.NoErr(a.openFirst(ctx, t))
	insertRow(ctx, t, conn, table, 1)
	insertRow(ctx, t, conn, table, 2)
	recs := readNThroughMiddleware(a.ctx(ctx), t, a.src, 1) // read, never acked
	is.True(len(recs) > 0)
	a.teardown(ctx, t)
	is.True(a.pos == nil)

	deadline := time.Now().Add(15 * time.Second)
	for {
		_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot('conduitslot')")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("drop the slot: %v", err)
		}
		time.Sleep(100 * time.Millisecond) // the walsender is on its way out
	}
	insertRow(ctx, t, conn, table, 3)
	return a, conn, table
}

// The reproduction of the loss found while answering review round 1 on #558:
// a restart with no saved position whose slot was dropped. Before the fix the
// source created a new slot at the current end of the WAL and started, and
// rows 1 and 2 (read, never acked) and 3 (written while no slot existed) were
// never delivered, with no error.
func TestStartPositionLost_SlotDroppedBeforeFirstAck_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	a, conn, _ := startPositionLostScenario(t, "snapshotMode", "never")

	err := a.open(ctx, t) // a restart: no LifecycleOnCreated
	a.teardown(ctx, t)
	is.True(err != nil)
	is.Equal(logrepl.CodeOf(err), logrepl.CodeStartPositionLost)
	is.True(strings.Contains(err.Error(), "logrepl.slotName"))
	// The refusal creates no slot, so every retry is refused too.
	is.True(!slotExists(ctx, t, conn, "conduitslot"))
	err = a.open(ctx, t)
	a.teardown(ctx, t)
	is.Equal(logrepl.CodeOf(err), logrepl.CodeStartPositionLost)

	// Recreating the connector (a new first start) accepts the loss.
	b := newSlotOwnerSource(a.cfg["url"], a.cfg["tables"], "pipeline-a:pg-recreated", "snapshotMode", "never")
	is.NoErr(b.openFirst(ctx, t))
	b.teardown(ctx, t)
}

// A snapshot does not make the restart safe: rows deleted since the first
// start would stay at the destination.
func TestStartPositionLost_SnapshotMode_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	a, _, _ := startPositionLostScenario(t, "snapshotMode", "initial")

	err := a.open(ctx, t)
	a.teardown(ctx, t)
	is.True(err != nil)
	is.Equal(logrepl.CodeOf(err), logrepl.CodeStartPositionLost)
}

// A restart with no saved position whose slot is still there resumes from it:
// the slot still holds everything that was not acked.
func TestStartPositionLost_SlotKept_Resumes(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	asConduitRestart(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.openFirst(ctx, t))
	insertRow(ctx, t, conn, table, 1)
	_ = readNThroughMiddleware(a.ctx(ctx), t, a.src, 1) // never acked
	a.teardown(ctx, t)

	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(ctx, t) })
	is.Equal(a.readOne(ctx, t), int64(1))
}
