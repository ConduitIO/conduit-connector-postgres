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
	"fmt"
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

// Review N1 on #558: a restart with no saved position whose own slot passes
// the owner check, and is dropped before the subscription opens it, is
// refused with CodeStartPositionLost. Before the fix the subscription was
// created with create-or-use, so a new slot was made at the current WAL and
// the source started: the row inserted while the first run's slot existed was
// never decoded.
func TestStartPositionLost_SlotDroppedAfterOwnerCheck_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	cfg := freshConfig(table, "conn-a")

	// First start: creates the slot, streams, stops (owner mark).
	i, err := NewCDCIterator(ctx, pool, cfg)
	is.NoErr(err)
	is.NoErr(i.StartSubscriber(ctx))
	waitForTest(t, "stream started", i.subscriberReady)
	is.NoErr(i.Teardown(ctx))
	exec(ctx, t, conn, "INSERT INTO "+table+" (id, key) VALUES (1, 'k1')") // held by the slot, never delivered

	// A restart before the first ack: the slot is this connector's and passes
	// the owner check; someone drops it right after.
	cfg.NotFirstStart = true
	afterIdentityCheck = func() {
		deadline := time.Now().Add(15 * time.Second)
		for {
			_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table)
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("drop the slot: %v", err)
				return
			}
			time.Sleep(100 * time.Millisecond) // the first run's walsender is on its way out
		}
	}
	t.Cleanup(func() { afterIdentityCheck = nil })

	i2, err := NewCDCIterator(ctx, pool, cfg)
	afterIdentityCheck = nil
	if err == nil {
		_ = i2.Teardown(ctx)
		t.Fatal("the restart opened on a slot created after the drop: row 1 is skipped")
	}
	is.Equal(CodeOf(err), CodeStartPositionLost)
	is.True(strings.Contains(err.Error(), "was dropped before the start opened it"))
	var n int
	is.NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", table).Scan(&n))
	is.Equal(n, 0) // no slot was created
}

// Review R1 on #558: the slot passes the fresh-start owner check, and someone
// drops it and creates it again under the same name before the subscription
// opens it. The new slot starts at the current WAL, so row 1, which the
// checked slot held, would be skipped. Before, the start accepted it: its
// limit was the confirmed_flush_lsn of whatever slot OpenSubscription found.
func TestSlotOwner_SlotReplacedAfterOwnerCheck_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	cfg := freshConfig(table, "conn-a")

	// First start: creates the slot, streams, stops (owner mark).
	i, err := NewCDCIterator(ctx, pool, cfg)
	is.NoErr(err)
	is.NoErr(i.StartSubscriber(ctx))
	waitForTest(t, "stream started", i.subscriberReady)
	is.NoErr(i.Teardown(ctx))
	exec(ctx, t, conn, "INSERT INTO "+table+" (id, key) VALUES (1, 'k1')") // held by the slot, never delivered

	cfg.NotFirstStart = true
	afterIdentityCheck = func() {
		deadline := time.Now().Add(15 * time.Second)
		for {
			_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Errorf("drop the slot: %v", err)
				return
			}
			time.Sleep(100 * time.Millisecond) // the first run's walsender is on its way out
		}
		if _, err := conn.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", table); err != nil {
			t.Errorf("create the slot again: %v", err)
		}
	}
	t.Cleanup(func() { afterIdentityCheck = nil })

	i2, err := NewCDCIterator(ctx, pool, cfg)
	afterIdentityCheck = nil
	if err == nil {
		// The refusal may also come when the stream holds the slot.
		err = i2.StartSubscriber(ctx)
		if err == nil {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			recs, rerr := i2.NextN(rctx, 10)
			cancel()
			_ = i2.Teardown(ctx)
			t.Fatalf("SILENT SKIP: the restart streamed from the replaced slot (read %d records, err %v); row 1 is lost", len(recs), rerr)
		}
		_ = i2.Teardown(ctx)
	}
	is.Equal(CodeOf(err), CodeSlotReplaced)
	is.True(strings.Contains(err.Error(), "changed after this start checked it"))
	is.True(strings.Contains(err.Error(), "This start has no saved position"))
}

// Review R1 on #558, the same window on a slot this start created: it is
// dropped and created again between CREATE_REPLICATION_SLOT and the read that
// follows it. The snapshot is exported from the created slot, so row 1,
// written after its consistent point and before the new slot's, would be in
// neither the snapshot nor the stream. Before, the limit was the
// confirmed_flush_lsn read after the create, which is the new slot's.
func TestSlotIdentity_SlotReplacedRightAfterCreate_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	internal.AfterSlotCreateHook = func() error {
		exec(ctx, t, conn, "INSERT INTO "+table+" (id, key) VALUES (1, 'k1')")
		deadline := time.Now().Add(15 * time.Second)
		for {
			_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", table)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("drop the slot: %w", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		_, err := conn.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", table)
		return err
	}
	t.Cleanup(func() { internal.AfterSlotCreateHook = nil })

	i, err := NewCDCIterator(ctx, pool, freshConfig(table, "conn-a"))
	internal.AfterSlotCreateHook = nil
	if err == nil {
		err = i.StartSubscriber(ctx)
		if err == nil {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			recs, rerr := i.NextN(rctx, 10)
			cancel()
			_ = i.Teardown(ctx)
			t.Fatalf("SILENT SKIP: the start streamed from the replaced slot (read %d records, err %v); row 1 is lost", len(recs), rerr)
		}
		_ = i.Teardown(ctx)
	}
	is.Equal(CodeOf(err), CodeSlotReplaced)
}

// Review R3 on #558: a fresh start whose owner check could not run (here its
// timeout ends before the peek) fails closed with a code, like a resume's.
func TestSlotOwner_FreshStartOwnerCheckFailed_Coded(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	cfg := freshConfig(table, "conn-a")
	i, err := NewCDCIterator(ctx, pool, cfg)
	is.NoErr(err)
	is.NoErr(i.Teardown(ctx))

	cfg.NotFirstStart = true
	cfg.IdentityCheckTimeout = time.Nanosecond
	i2, err := NewCDCIterator(ctx, pool, cfg)
	if err == nil {
		_ = i2.Teardown(ctx)
		t.Fatal("the start used the slot although its owner check did not run")
	}
	is.Equal(CodeOf(err), CodeSlotIdentityCheckFailed)
	is.True(strings.Contains(err.Error(), "could not check the owner of replication slot"))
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

// Review N4 on #558: the owner check of a resume reads the whole WAL a slot
// with no owner mark retains (every slot last used by v0.28.4). When it runs
// out of logrepl.slotIdentity.checkTimeout, the refusal says so, and that
// raising the timeout for that start is the remedy.
func TestCheckResumeOwner_Timeout_NamesUpgradeCost(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	test.CreatePublication(t, conn, table, []string{table})
	test.CreateReplicationSlot(t, conn, table) // no owner mark, like a v0.28.4 slot
	server, err := internal.ReadServerInfo(ctx, pool)
	is.NoErr(err)
	if !server.BeaconsSupported() {
		t.Skip("the owner check needs a server that carries beacons")
	}

	c := freshConfig(table, "conn-a")
	c.LSN = 1 // a saved position
	c.IdentityCheckTimeout = time.Nanosecond
	err = checkResumeOwner(ctx, pool, c, server, slotIdentityCheck{outcome: identityCovered})
	is.True(err != nil)
	is.Equal(CodeOf(err), CodeSlotIdentityCheckFailed)
	is.True(strings.Contains(err.Error(), "upgrading from v0.28.4"))
	is.True(strings.Contains(err.Error(), "Raise logrepl.slotIdentity.checkTimeout for this start"))

	c.IdentityCheckTimeout = 0 // the default
	is.NoErr(checkResumeOwner(ctx, pool, c, server, slotIdentityCheck{outcome: identityCovered}))
}

// heldConfirmedLimit picks the limit VerifyHeld and the pre-stream beacon
// guard hold the slot to. Review L3 on #558: a fresh start that read a NULL
// confirmed_flush_lsn (confirmedRead with confirmed 0) keeps limit 0, which
// refuses any slot, and never falls back to the slot the subscription found.
func TestHeldConfirmedLimit(t *testing.T) {
	const found = 0x200 // sub.ConfirmedFlushLSN: read after the checks, possibly another slot's
	tests := []struct {
		name  string
		sub   *internal.Subscription
		ident slotIdentityCheck
		want  uint64
	}{
		{"created by this start", &internal.Subscription{TXSnapshotID: "snap", CreatedConfirmedLSN: 0x100, ConfirmedFlushLSN: found},
			slotIdentityCheck{confirmed: 0x50, confirmedRead: true}, 0x100},
		{"checked or read before the owner check", &internal.Subscription{ConfirmedFlushLSN: found},
			slotIdentityCheck{confirmed: 0x50}, 0x50},
		{"read as NULL before the owner check", &internal.Subscription{ConfirmedFlushLSN: found},
			slotIdentityCheck{confirmed: 0, confirmedRead: true}, 0},
		{"not read (import, slot missing at the identity check)", &internal.Subscription{ConfirmedFlushLSN: found},
			slotIdentityCheck{}, found},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is.New(t).Equal(uint64(heldConfirmedLimit(tt.sub, tt.ident)), tt.want)
		})
	}
}

// Review L1 on #558: a fresh start whose own slot was replaced finds a slot
// with no owner mark of its own, and taking it over adopts the replacement.
// The refusal's fix, which offers the takeover, and the takeover warning both
// say that this source's own unread changes can be lost.
func TestSlotTakeover_TextsNameThisSourcesLoss(t *testing.T) {
	is := is.New(t)
	const loss = "can also lose changes this source has not read yet"
	e := newSlotOwnedElsewhereError(CDCConfig{SlotName: "s"}, "it holds no owner mark")
	is.True(strings.Contains(e.Fix, loss))
	is.True(strings.Contains(e.Fix, "only when you accept that"))
	w := freshStartTakeoverWarning("s", "it holds no owner mark")
	is.True(strings.HasPrefix(w, "SLOT TAKEOVER ACCEPTED"))
	is.True(strings.Contains(w, loss))
}

// warnReplacedAccepted on a start with no saved position (logrepl.allowWALGap
// accepting a fresh start's slot that changed after the check) names no
// position, instead of describeSavedPosition's "snapshot in progress".
func TestReplacedAcceptedText_NoSavedPosition(t *testing.T) {
	is := is.New(t)
	saved, msg := replacedAcceptedText(CDCConfig{SlotName: "s"})
	is.Equal(saved, "none (this start has no saved position)")
	is.True(!strings.Contains(msg, "saved position and"))
	is.True(strings.Contains(msg, "changed after this start checked it"))

	saved, msg = replacedAcceptedText(CDCConfig{SlotName: "s", LSN: 0x100})
	is.Equal(saved, "last acked change at LSN 0/100")
	is.True(strings.Contains(msg, "not the slot of the saved position"))
}
