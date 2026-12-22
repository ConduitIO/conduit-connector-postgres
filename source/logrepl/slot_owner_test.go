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
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

func freshConfig(table, owner string) CDCConfig {
	return CDCConfig{
		Tables: []string{table}, TableKeys: map[string]string{table: "id"},
		PublicationName: table, SlotName: table, BatchSize: 2, OwnerID: owner,
	}
}

// A fresh start refuses an inactive slot it has no owner mark in (created by
// hand, by another client, or by a version before v0.28.5), and takes it
// over only with allowSlotTakeover; after that the slot is its own (#557).
func TestSlotOwner_ForeignInactiveSlot_RefusedThenTakenOver(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table})
	})
	test.CreatePublication(t, conn, table, []string{table})
	test.CreateReplicationSlot(t, conn, table)

	_, err := NewCDCIterator(ctx, pool, freshConfig(table, "conn-a"))
	is.Equal(CodeOf(err), CodeSlotOwnedElsewhere)
	_, err = NewCDCIterator(ctx, pool, freshConfig(table, "")) // no connector ID: nothing to prove it by
	is.Equal(CodeOf(err), CodeSlotOwnedElsewhere)

	c := freshConfig(table, "conn-a")
	c.AllowSlotTakeover = true
	i, err := NewCDCIterator(ctx, pool, c)
	is.NoErr(err)
	is.NoErr(i.Teardown(ctx))

	i, err = NewCDCIterator(ctx, pool, freshConfig(table, "conn-a")) // the takeover's stamp is its mark
	is.NoErr(err)
	is.NoErr(i.Teardown(ctx))
	_, err = NewCDCIterator(ctx, pool, freshConfig(table, "conn-b"))
	is.Equal(CodeOf(err), CodeSlotOwnedElsewhere)
}

// A slot created by someone else between the fresh start's check (no slot)
// and its CREATE_REPLICATION_SLOT is refused, not taken over (#557). Before,
// the create's duplicate error was logged and the slot used.
func TestSlotOwner_SlotCreatedAfterCheck_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table})
	})

	afterIdentityCheck = func() { test.CreateReplicationSlot(t, conn, table) }
	t.Cleanup(func() { afterIdentityCheck = nil })

	_, err := NewCDCIterator(ctx, pool, freshConfig(table, "conn-a"))
	is.Equal(CodeOf(err), CodeSlotOwnedElsewhere)
}

func TestOwnerTag(t *testing.T) {
	is := is.New(t)
	is.Equal(internal.OwnerTag("", "conduitslot"), "")
	a := internal.OwnerTag("p:a", "conduitslot")
	is.Equal(len(a), 32)
	is.True(a != internal.OwnerTag("p:b", "conduitslot"))
	is.True(a != internal.OwnerTag("p:a", "conduitslot2"))
	is.True(a != internal.PublicationOwnerTag("p:a", "conduitslot"))
}

// A start whose START_REPLICATION fails (another connection took the slot
// after the checks) returns "logical replication did not start" and leaves
// no walsender behind: the caller never gets an iterator to tear down, so a
// leaked replication connection would stay until the process exits. This
// was TestSource_FailedCDCStartInOpenReleasesTheConnection's case, a second
// fresh start on a held slot, which #557 now refuses before any connection
// is acquired.
func TestCombinedIterator_FailedStartReleasesTheConnection(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString+"&application_name="+table)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table})
	})
	walsenders := func() int {
		var n int
		is.NoErr(conn.QueryRow(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender' AND application_name = $1", table).Scan(&n))
		return n
	}
	cfg := slotGapConfig(table, opencdc.Position{}, false)
	cfg.OwnerID = "conn-a"

	// The first start creates the slot; the second (no position saved) finds
	// it as its own.
	it, err := NewCombinedIterator(ctx, pool, cfg)
	is.NoErr(err)
	is.NoErr(it.Teardown(ctx))

	afterIdentityCheck = func() { holdSlot(ctx, t, table, table) }
	t.Cleanup(func() { afterIdentityCheck = nil })
	_, err = NewCombinedIterator(ctx, pool, cfg)
	afterIdentityCheck = nil
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), "logical replication did not start"))

	deadline := time.Now().Add(5 * time.Second)
	for walsenders() != 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	is.Equal(walsenders(), 0) // the failed start's replication connection is closed
}
