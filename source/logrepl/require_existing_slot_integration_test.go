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
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/matryer/is"
)

func requireExistingConfig(table string) Config {
	c := slotGapConfig(table, nil, false)
	c.RequireExistingSlot = true
	return c
}

func countSlotAndPublication(ctx context.Context, t *testing.T, pool *pgxpool.Pool, name string) (slots, pubs int) {
	t.Helper()
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", name).Scan(&slots); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pg_publication WHERE pubname=$1", name).Scan(&pubs); err != nil {
		t.Fatal(err)
	}
	return slots, pubs
}

func requireExistingSetup(t *testing.T) (context.Context, *pgxpool.Pool, string) {
	t.Helper()
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	t.Cleanup(cancel)
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	table := test.SetupTestTable(ctx, t, pool)
	t.Cleanup(func() {
		_ = Cleanup(context.Background(), CleanupConfig{URL: pool.Config().ConnString(), SlotName: table, PublicationName: table})
	})
	return ctx, pool, table
}

// Invariant 3: a pipeline with no position whose slot is gone must not create
// one at the current WAL. Before logrepl.requireExistingSlot the start
// succeeded and delivered nothing written before it.
func TestRequireExistingSlot_SlotMissing(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	is := is.New(t)

	it, err := NewCombinedIterator(ctx, pool, requireExistingConfig(table))
	if err == nil {
		_ = it.Teardown(ctx)
		t.Fatal("SILENT START: Open created a slot at the current WAL although logrepl.requireExistingSlot is set")
	}
	is.Equal(CodeOf(err), CodeSlotMissing)

	slots, pubs := countSlotAndPublication(ctx, t, pool, table)
	is.Equal(slots, 0) // the refusal created nothing, so a retry cannot find a slot and see no gap
	is.Equal(pubs, 0)
}

// The publication is never created after the slot: pgoutput would skip its
// tables' earlier WAL.
func TestRequireExistingSlot_PublicationMissing(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	is := is.New(t)
	test.CreateReplicationSlot(t, pool, table)

	it, err := NewCombinedIterator(ctx, pool, requireExistingConfig(table))
	if err == nil {
		_ = it.Teardown(ctx)
		t.Fatal("SILENT START: Open created the publication after the slot although logrepl.requireExistingSlot is set")
	}
	is.Equal(CodeOf(err), CodePublicationMissing)

	_, pubs := countSlotAndPublication(ctx, t, pool, table)
	is.Equal(pubs, 0)
}

// The state the cutover leaves: publication and slot exist, nothing has been
// acked. A change committed after the slot was created and before the pipeline
// started is delivered, the point of requiring the slot.
func TestRequireExistingSlot_Exists_DeliversChangesSinceSlotCreation(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	is := is.New(t)
	test.CreatePublication(t, pool, table, []string{table})
	test.CreateReplicationSlot(t, pool, table)
	slotGapInsert(ctx, t, pool, table, "before-start")

	it, err := NewCombinedIterator(ctx, pool, requireExistingConfig(table))
	is.NoErr(err)
	defer func() { _ = it.Teardown(ctx) }()

	is.Equal(slotGapReadKeys(ctx, t, it, 1), []string{"before-start"})
}

// A slot dropped after the pre-check must not be created by the subscription.
func TestRequireExistingSlot_SlotDroppedAfterCheck(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	is := is.New(t)
	test.CreatePublication(t, pool, table, []string{table})
	test.CreateReplicationSlot(t, pool, table)

	afterSlotCheck = func() {
		_, err := pool.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table)
		if err != nil {
			t.Errorf("drop slot: %v", err)
		}
	}
	t.Cleanup(func() { afterSlotCheck = nil })

	it, err := NewCombinedIterator(ctx, pool, requireExistingConfig(table))
	if err == nil {
		_ = it.Teardown(ctx)
		t.Fatal("SILENT START: the subscription created the slot dropped after the check")
	}
	is.Equal(CodeOf(err), CodeSlotMissing)
	slots, _ := countSlotAndPublication(ctx, t, pool, table)
	is.Equal(slots, 0)
}

// logrepl.allowWALGap asks for the opposite; source.Config.Validate refuses
// the pair, and the iterator, handed both directly, still refuses to create.
func TestRequireExistingSlot_AllowWALGapDoesNotOverride(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	is := is.New(t)

	pos := slotGapRun1(ctx, t, pool, table)
	slotGapDropSlot(ctx, t, pool, table)

	c := slotGapConfig(table, pos, false)
	c.RequireExistingSlot, c.AllowWALGap = true, true
	it, err := NewCombinedIterator(ctx, pool, c)
	if err == nil {
		_ = it.Teardown(ctx)
		t.Fatal("DATA LOSS: allowWALGap created the slot although logrepl.requireExistingSlot is set")
	}
	is.Equal(CodeOf(err), CodeSlotWALGap)
	slots, _ := countSlotAndPublication(ctx, t, pool, table)
	is.Equal(slots, 0)
}

// slotMismatchOpen opens the iterator on the name of a slot that is not this
// connector's, with and without logrepl.requireExistingSlot, and checks the
// refusal and that it created nothing.
func slotMismatchOpen(ctx context.Context, t *testing.T, pool *pgxpool.Pool, table string) {
	t.Helper()
	for _, require := range []bool{false, true} {
		c := slotGapConfig(table, nil, false)
		c.RequireExistingSlot = require
		it, err := NewCombinedIterator(ctx, pool, c)
		if err == nil {
			_ = it.Teardown(ctx)
			t.Fatalf("SILENT START on a slot that is not a pgoutput slot of this database (requireExistingSlot=%v)", require)
		}
		if got := CodeOf(err); got != CodeSlotMismatch {
			t.Fatalf("requireExistingSlot=%v: code %q, want %q: %v", require, got, CodeSlotMismatch, err)
		}
		_, pubs := countSlotAndPublication(ctx, t, pool, table)
		if pubs != 0 {
			t.Fatalf("the refusal created a publication")
		}
	}
}

func dropSlotLater(t *testing.T, pool *pgxpool.Pool, name string) {
	t.Helper()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", name)
	})
}

// A logical slot of another plugin has the configured name.
func TestSlotMismatch_WrongPlugin(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	_, err := pool.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'test_decoding')", table)
	is.New(t).NoErr(err)
	dropSlotLater(t, pool, table)
	slotMismatchOpen(ctx, t, pool, table)
}

// A pgoutput slot of another database has the configured name. The other
// database is meroxadb_sqlascii, which the test stack already has.
func TestSlotMismatch_OtherDatabase(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	other := test.ConnectPool(ctx, t, test.SQLASCIIRepmgrConnString)
	_, err := other.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", table)
	is.New(t).NoErr(err)
	dropSlotLater(t, other, table)
	slotMismatchOpen(ctx, t, pool, table)
}

// A physical slot has the configured name.
func TestSlotMismatch_PhysicalSlot(t *testing.T) {
	ctx, pool, table := requireExistingSetup(t)
	_, err := pool.Exec(ctx, "SELECT pg_create_physical_replication_slot($1)", table)
	is.New(t).NoErr(err)
	dropSlotLater(t, pool, table)
	slotMismatchOpen(ctx, t, pool, table)
}
