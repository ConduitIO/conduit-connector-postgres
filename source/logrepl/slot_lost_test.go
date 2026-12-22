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
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/test"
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
