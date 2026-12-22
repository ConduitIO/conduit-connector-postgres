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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

// A slot dropped while the source streams stops the read with
// CodeSlotLost, not only the server's "terminating connection" error.
func TestCDCIterator_SlotDroppedMidRun_SlotLost(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	i, err := NewCDCIterator(ctx, pool, CDCConfig{
		Tables: []string{table}, TableKeys: map[string]string{table: "id"},
		PublicationName: table, SlotName: table, BatchSize: 2, OwnerID: "conn-a",
	})
	is.NoErr(err)
	t.Cleanup(func() { _ = i.Teardown(context.Background()) })
	is.NoErr(i.StartSubscriber(ctx))
	waitForTest(t, "stream started", i.subscriberReady)

	// What an operator does to drop a slot in use: end its walsender, then
	// drop it before the source reconnects (it never does).
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, _ = conn.Exec(ctx, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active", table)
		if _, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("could not drop the slot")
		}
		time.Sleep(100 * time.Millisecond)
	}

	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err = i.NextN(rctx, 1)
	is.True(err != nil)
	is.Equal(CodeOf(err), CodeSlotLost)

	// Review R2 on #558: logrepl.allowWALGap helps only a source with a saved
	// position; before the first ack the restart is start_position_lost
	// whatever it says, so the fix must not offer it unqualified.
	var se *SlotError
	is.True(errors.As(err, &se))
	is.True(strings.Contains(se.Fix, "Only with a saved position"))
	is.True(strings.Contains(se.Fix, "before the first acknowledgement logrepl.allowWALGap does not apply"))
}

// Review N3 on #558: the slot is not held during the snapshot, so it can be
// dropped then. The snapshot finishes, and the hand-off to CDC stops the read
// with CodeSlotLost, like a slot dropped mid-stream. Before, the server's
// "replication slot ... does not exist" error came through with no code.
func TestCombinedIterator_SlotDroppedDuringSnapshot_SlotLost(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	pool := test.ConnectPool(ctx, t, url)
	table := test.SetupTestTable(ctx, t, pool)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})

	it, err := NewCombinedIterator(ctx, pool, Config{
		Position:        opencdc.Position{},
		Tables:          []string{table},
		TableKeys:       map[string]string{table: "id"},
		PublicationName: table,
		SlotName:        table,
		OwnerID:         "test-connector",
		WithSnapshot:    true,
	})
	is.NoErr(err)
	t.Cleanup(func() { _ = it.Teardown(context.Background()) })
	it.beforeHandoff = func() {
		_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table)
		is.NoErr(err) // inactive during the snapshot
	}

	var readErr error
	for deadline := time.Now().Add(30 * time.Second); readErr == nil && time.Now().Before(deadline); {
		nctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		recs, err := it.NextN(nctx, 10)
		cancel()
		for _, r := range recs {
			is.NoErr(it.Ack(ctx, r.Position))
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			readErr = err
		}
	}
	is.True(readErr != nil)
	is.Equal(CodeOf(readErr), CodeSlotLost)
}

// startSlotLostIterator opens a CDC iterator on a new table and slot and
// starts its stream.
func startSlotLostIterator(ctx context.Context, t *testing.T) (*CDCIterator, *pgx.Conn, string) {
	t.Helper()
	is := is.New(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	i, err := NewCDCIterator(ctx, pool, CDCConfig{
		Tables: []string{table}, TableKeys: map[string]string{table: "id"},
		PublicationName: table, SlotName: table, BatchSize: 1, OwnerID: "conn-a",
	})
	is.NoErr(err)
	i.sub.StatusTimeout = 300 * time.Millisecond
	t.Cleanup(func() { _ = i.Teardown(context.Background()) })
	is.NoErr(i.StartSubscriber(ctx))
	waitForTest(t, "stream started", i.subscriberReady)
	return i, conn, table
}

// readAckOne reads one record and acks it, then waits until the slot's
// confirmed_flush_lsn moved past where it was, so that the run has reported
// a flush position of its own.
func readAckOne(ctx context.Context, t *testing.T, i *CDCIterator, conn *pgx.Conn, table string) {
	t.Helper()
	is := is.New(t)
	before := slotConfirmed(ctx, t, conn, table)
	exec(ctx, t, conn, "INSERT INTO "+table+" (id, key) VALUES (1, 'k1')")
	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	recs, err := i.NextN(rctx, 1)
	is.NoErr(err)
	is.Equal(len(recs), 1)
	is.NoErr(i.Ack(ctx, recs[0].Position))
	waitForTest(t, "the ack reported", func() bool { return slotConfirmed(ctx, t, conn, table) > before })
}

func slotConfirmed(ctx context.Context, t *testing.T, conn *pgx.Conn, slot string) pglogrepl.LSN {
	t.Helper()
	var s string
	is.New(t).NoErr(conn.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&s))
	lsn, err := pglogrepl.ParseLSN(s)
	is.New(t).NoErr(err)
	return lsn
}

// terminateSlotWalsender ends the walsender streaming from the slot, and with
// recreate drops the slot and creates it again under the same name before the
// source could reconnect (it never does).
func terminateSlotWalsender(ctx context.Context, t *testing.T, conn *pgx.Conn, slot string, recreate bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, _ = conn.Exec(ctx, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active", slot)
		if !recreate {
			var active bool
			if err := conn.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&active); err == nil && !active {
				return
			}
		} else if _, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", slot); err == nil {
			exec(ctx, t, conn, "SELECT pg_create_logical_replication_slot('"+slot+"', 'pgoutput')")
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("could not end the slot's walsender")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Review R6 on #558: a slot dropped and created again under the same name
// while the source streams ends the walsender with the same 57P01 as a plain
// terminate. The read stops with CodeSlotReplaced, not the server's error
// with no code, both before the first ack and after one.
func TestCDCIterator_SlotReplacedMidRun_SlotReplaced(t *testing.T) {
	for _, acked := range []bool{false, true} {
		t.Run(fmt.Sprintf("acked=%v", acked), func(t *testing.T) {
			is := is.New(t)
			ctx := test.Context(t)
			i, conn, table := startSlotLostIterator(ctx, t)
			if acked {
				readAckOne(ctx, t, i, conn, table)
			}
			terminateSlotWalsender(ctx, t, conn, table, true)
			exec(ctx, t, conn, "INSERT INTO "+table+" (id, key) VALUES (2, 'k2')")

			rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			_, err := i.NextN(rctx, 1)
			is.True(err != nil)
			is.Equal(CodeOf(err), CodeSlotReplaced)
			var se *SlotError
			is.True(errors.As(err, &se))
			is.True(strings.Contains(se.Message, "was replaced while this source streamed from it"))
		})
	}
}

// The other side of R6: a walsender ended with the slot kept is the same
// slot, so the read stops with the server's error and no slot code (a restart
// resumes from it). This is what keeps the R6 check from refusing an intact
// slot after the run reported flush positions of its own.
func TestCDCIterator_WalsenderTerminatedMidRun_SlotKept_NotReplaced(t *testing.T) {
	for _, acked := range []bool{false, true} {
		t.Run(fmt.Sprintf("acked=%v", acked), func(t *testing.T) {
			is := is.New(t)
			ctx := test.Context(t)
			i, conn, table := startSlotLostIterator(ctx, t)
			if acked {
				readAckOne(ctx, t, i, conn, table)
			}
			terminateSlotWalsender(ctx, t, conn, table, false)

			rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			_, err := i.NextN(rctx, 1)
			is.True(err != nil)
			is.Equal(CodeOf(err), Code(""))
			is.True(strings.Contains(err.Error(), "57P01"))
		})
	}
}
