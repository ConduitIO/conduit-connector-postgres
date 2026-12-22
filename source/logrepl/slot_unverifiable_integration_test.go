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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/matryer/is"
)

// Servers that cannot carry slot identity beacons (#508): Postgres 13 and
// standbys. The saved position is the only proof of the slot there, so a
// slot past it is refused with slot_identity_unverifiable unless
// logrepl.allowUnverifiedSlot, and the connector holds its idle slot at the
// last acked record so that a healthy restart is proven by the position.
// The Postgres 13 tests skip on a server with beacons; test/unverifiable/run.sh
// runs them against the official postgres:13 image, and the standby test
// against a postgres:16 primary and hot standby.

func requireBeaconlessServer(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	info, err := internal.ReadServerInfo(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if info.BeaconsSupported() {
		t.Skipf("server %d carries slot identity beacons; this test needs one that cannot (Postgres 13: test/unverifiable/run.sh)", info.Version)
	}
}

func unverifiableSetup(ctx context.Context, t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	requireBeaconlessServer(ctx, t, pool)
	table := test.SetupTestTable(ctx, t, pool)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: pool.Config().ConnString(), SlotName: table, PublicationName: table})
	})
	return pool, table
}

// unverifiableAdvanced is the loss case: run 1 delivers and acks "acked",
// "lost" is written, another client advances the slot past it, and "after"
// is written. A start that accepts the slot delivers "after" and never
// "lost".
func unverifiableAdvanced(ctx context.Context, t *testing.T, pool *pgxpool.Pool, table string) opencdc.Position {
	t.Helper()
	pos := slotGapRun1(ctx, t, pool, table)
	slotGapInsert(ctx, t, pool, table, "lost")
	slotGapAdvance(ctx, t, pool, table)
	slotGapInsert(ctx, t, pool, table, "after")
	if c, b := slotIDConfirmed(ctx, t, pool, table), slotIDBound(t, pos); c <= b {
		t.Fatalf("the advance left the slot at %s, not past the saved position %s", c, b)
	}
	return pos
}

// The idle advance moves a healthy slot past the saved position (measured on
// 13.23: bound 0/160C538, confirmed_flush_lsn 0/160D938 after one status
// update), which on this server cannot be told from another client's
// advance. The connector holds the idle slot at the last acked record, so
// the restart is proven by the position and resumes. Before #508 the slot
// went past the position (and was accepted unverified).
func TestSlotIdentity_Unverifiable_IdleSlotHeldAndResumes(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := unverifiableSetup(ctx, t)
	other := test.SetupTestTable(ctx, t, pool)

	lctx, logs := slotIDLogs(ctx)
	it, err := NewCombinedIterator(lctx, pool, slotGapConfig(table, opencdc.Position{}, false))
	is.NoErr(err)
	slotGapInsert(ctx, t, pool, table, "acked")
	recs := slotIDReadRecords(ctx, t, it, 1)
	is.Equal(slotIDKeys(recs), []string{"acked"})
	pos := recs[0].Position
	bound := slotIDBound(t, pos)
	is.True(strings.Contains(logs.String(), string(CodeSlotIdentityUnsupported))) // the hold is announced

	// Unrelated WAL for three status intervals (10s each) while idle.
	for deadline := time.Now().Add(32 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		slotGapInsert(ctx, t, pool, other, fmt.Sprintf("noise-%d", time.Now().UnixNano()))
		if c := slotIDConfirmed(ctx, t, pool, table); c > bound {
			t.Fatalf("the idle slot advanced to %s, past the saved position %s", c, bound)
		}
	}
	is.NoErr(it.Teardown(ctx))
	confirmed := slotIDConfirmed(ctx, t, pool, table)
	t.Logf("saved position bound %s, confirmed_flush_lsn after idling %s", bound, confirmed)
	is.True(confirmed <= bound)

	slotGapInsert(ctx, t, pool, table, "while-stopped")
	lctx, logs = slotIDLogs(ctx)
	it, err = NewCombinedIterator(lctx, pool, slotGapConfig(table, pos, false))
	is.NoErr(err)
	is.Equal(slotGapReadKeys(ctx, t, it, 1), []string{"while-stopped"})
	is.NoErr(it.Teardown(ctx))
	is.True(strings.Contains(logs.String(), identityCovered.String()))
	is.True(!strings.Contains(logs.String(), string(CodeSlotIdentityUnverifiable)))
}

// slotIDReadRecords reads and acks CDC records until it has want of them
// (or 20 seconds passed), like slotGapReadKeys, and returns the records.
func slotIDReadRecords(ctx context.Context, t *testing.T, it *CombinedIterator, want int) []opencdc.Record {
	t.Helper()
	var out []opencdc.Record
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for len(out) < want {
		recs, err := it.NextN(ctx, 10)
		if err != nil {
			break
		}
		for _, r := range recs {
			if pos, err := position.ParseSDKPosition(r.Position); err != nil || pos.Type != position.TypeCDC {
				continue
			}
			if err := it.Ack(ctx, r.Position); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
	}
	return out
}

// slotIDKeys is the "key" column of each record, in order.
func slotIDKeys(recs []opencdc.Record) []string {
	keys := make([]string, 0, len(recs))
	for _, r := range recs {
		k := r.Payload.After.(opencdc.StructuredData)["key"]
		if b, ok := k.([]byte); ok {
			k = string(b)
		}
		keys = append(keys, fmt.Sprint(k))
	}
	return keys
}

// Invariant 3 (#508): another client advanced the slot past a change the
// pipeline never delivered. On this server nothing tells that slot from the
// pipeline's own, so the start is refused instead of skipping "lost". Before
// #508 it opened with a slot_identity_unsupported warning and delivered only
// "after" (measured on 13.23).
func TestSlotIdentity_Unverifiable_AdvancedByAnotherClient_Refused(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := unverifiableSetup(ctx, t)
	pos := unverifiableAdvanced(ctx, t, pool, table)
	before := slotIDConfirmed(ctx, t, pool, table)

	it, err := NewCombinedIterator(ctx, pool, slotGapConfig(table, pos, false))
	if err == nil {
		got := slotGapReadKeys(ctx, t, it, 1)
		_ = it.Teardown(ctx)
		t.Fatalf("SILENT SKIP: opened on a slot another client advanced; delivered %v, never [lost]", got)
	}
	is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)
	var se *SlotError
	is.True(errors.As(err, &se))
	is.Equal(se.Path, slotNamePath)
	is.True(strings.Contains(se.Fix, "logrepl.allowUnverifiedSlot: true"))
	is.Equal(slotIDConfirmed(ctx, t, pool, table), before) // the refusal does not touch the slot

	// A retry is refused the same way.
	_, err = NewCombinedIterator(ctx, pool, slotGapConfig(table, pos, false))
	is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)
}

// logrepl.allowUnverifiedSlot is the explicit opt-in: the start opens with an
// UNVERIFIED SLOT ACCEPTED warning, and what the other client skipped stays
// lost. Removing the setting after the first change was delivered is safe:
// that change's position is past the slot's confirmed_flush_lsn, and the
// idle slot is held there, so the next start is proven by the position.
func TestSlotIdentity_Unverifiable_AllowUnverifiedSlot_AcceptsWithWarning(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := unverifiableSetup(ctx, t)
	pos := unverifiableAdvanced(ctx, t, pool, table)

	cfg := slotGapConfig(table, pos, false)
	cfg.AllowUnverifiedSlot = true
	lctx, logs := slotIDLogs(ctx)
	it, err := NewCombinedIterator(lctx, pool, cfg)
	is.NoErr(err)
	recs := slotIDReadRecords(ctx, t, it, 1)
	is.Equal(slotIDKeys(recs), []string{"after"}) // "lost" was skipped by the other client's advance
	is.NoErr(it.Teardown(ctx))
	out := logs.String()
	is.True(strings.Contains(out, string(CodeSlotIdentityUnverifiable)))
	is.True(strings.Contains(out, "UNVERIFIED SLOT ACCEPTED"))

	// The setting removed after the first delivered change.
	next := recs[len(recs)-1].Position
	is.True(slotIDConfirmed(ctx, t, pool, table) <= slotIDBound(t, next))
	slotGapInsert(ctx, t, pool, table, "later")
	lctx, logs = slotIDLogs(ctx)
	it, err = NewCombinedIterator(lctx, pool, slotGapConfig(table, next, false))
	is.NoErr(err)
	is.Equal(slotGapReadKeys(ctx, t, it, 1), []string{"later"})
	is.NoErr(it.Teardown(ctx))
	is.True(!strings.Contains(logs.String(), string(CodeSlotIdentityUnverifiable)))
}

// A snapshot position names no LSN, so on this server it cannot prove the
// slot: a restart during or right after the snapshot is refused (an outage
// with a fix, never a loss) and accepted with the opt-in.
func TestSlotIdentity_Unverifiable_SnapshotPosition_Refused(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := unverifiableSetup(ctx, t)
	slotGapInsert(ctx, t, pool, table, "s1", "s2", "s3", "s4", "s5", "s6")

	i1, err := NewCombinedIterator(ctx, pool, slotGapConfig(table, opencdc.Position{}, true))
	is.NoErr(err)
	recs, err := i1.NextN(ctx, 2)
	is.NoErr(err)
	pos := recs[len(recs)-1].Position
	is.NoErr(i1.Ack(ctx, pos))
	is.NoErr(i1.Teardown(ctx))
	is.Equal(mustParse(t, pos).Type, position.TypeSnapshot)

	_, err = NewCombinedIterator(ctx, pool, slotGapConfig(table, pos, true))
	is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)

	cfg := slotGapConfig(table, pos, true)
	cfg.AllowUnverifiedSlot = true
	i2, err := NewCombinedIterator(ctx, pool, cfg)
	is.NoErr(err)
	is.NoErr(i2.Teardown(ctx))
}

// #447 N5, unchanged by #508: a position that carries an identity (written
// on a primary that can keep one) is refused with slot_identity_unprovable
// here, not slot_identity_unverifiable, and logrepl.allowUnverifiedSlot does
// not accept it.
func TestSlotIdentity_UnsupportedServer_IdentityPositionUnprovable(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := unverifiableSetup(ctx, t)
	pos := unverifiableAdvanced(ctx, t, pool, table)
	is.Equal(mustParse(t, pos).SlotIdentity, "") // no identity is written where none can be kept

	withID := slotIDRewrite(t, pos, func(p *position.Position) { p.SlotIdentity = internal.NewSlotIdentity() })
	cfg := slotGapConfig(table, withID, false)
	cfg.AllowUnverifiedSlot = true
	_, err := NewCombinedIterator(ctx, pool, cfg)
	is.Equal(CodeOf(err), CodeSlotIdentityUnprovable)
}

// The refusal itself, on the default test server: resolveSlotIdentity is
// given the ServerInfo of a server without beacons (Postgres 13, a standby
// on 16 and 17) and a position without an identity, against a slot another
// client advanced past it. It runs in `make test` and the guard mutation
// gate, which have no Postgres 13.
func TestResolveSlotIdentity_BeaconlessServer_RefusesSlotPastPosition(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := slotIDSetup(ctx, t)
	pos := slotGapRun1(ctx, t, pool, table)
	slotGapInsert(ctx, t, pool, table, "lost")
	slotGapAdvance(ctx, t, pool, table)
	pp := mustParse(t, slotIDRewrite(t, pos, func(p *position.Position) { p.SlotIdentity = "" }))
	lsn, err := pp.LSN()
	is.NoErr(err)
	commit, err := pp.TxCommit()
	is.NoErr(err)
	c := CDCConfig{LSN: lsn, TxCommitLSN: commit, TxSeq: pp.TxSeq, SlotName: table, PublicationName: table, StartPosition: pp}
	is.True(slotIDConfirmed(ctx, t, pool, table) > commit)

	for _, server := range []internal.ServerInfo{
		{Version: 130023},
		{Version: 160000, InRecovery: true},
		{Version: 170000, InRecovery: true},
	} {
		_, err := resolveSlotIdentity(ctx, pool, c, server)
		is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)

		opt := c
		opt.AllowUnverifiedSlot = true
		lctx, logs := slotIDLogs(ctx)
		res, err := resolveSlotIdentity(lctx, pool, opt, server)
		is.NoErr(err)
		is.Equal(res.outcome, identityUnsupported)
		is.Equal(res.identity, "") // no identity on a server that cannot keep one
		is.True(strings.Contains(logs.String(), "UNVERIFIED SLOT ACCEPTED"))

		// allowWALGap is not this opt-in: it does not accept the slot.
		gap := c
		gap.AllowWALGap = true
		_, err = resolveSlotIdentity(ctx, pool, gap, server)
		is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)
	}
}

// A standby (Postgres 16+ decodes on a standby, but cannot write beacons).
// The connector cannot start there today: creating the publication fails on
// a read-only server, before the slot is checked. The check is driven
// directly against a slot on the real standby with the standby's own
// ServerInfo: at or below the position it is accepted, advanced past it by
// another client it is refused, and accepted with the opt-in.
func TestSlotIdentity_Unverifiable_Standby(t *testing.T) {
	pu, su := os.Getenv("UNVERIFIABLE_PRIMARY_URL"), os.Getenv("UNVERIFIABLE_STANDBY_URL")
	if pu == "" || su == "" {
		t.Skip("needs a primary and a hot standby on Postgres 16+: test/unverifiable/run.sh")
	}
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()
	is := is.New(t)
	primary := test.ConnectPool(ctx, t, pu)
	standby := test.ConnectPool(ctx, t, su)
	server, err := internal.ReadServerInfo(ctx, standby)
	is.NoErr(err)
	is.True(server.InRecovery)
	is.True(!server.BeaconsSupported())

	table := fmt.Sprintf("unverifiable_standby_%d", time.Now().UnixNano()%1e9)
	test.SetupEmptyTestTableWithName(ctx, t, primary, table)
	_, err = primary.Exec(ctx, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLE %q", table, table))
	is.NoErr(err)
	t.Cleanup(func() {
		_, _ = standby.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", table)
		_, _ = primary.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", table))
	})
	unverifiableReplayed(ctx, t, primary, standby)

	// The connector itself stops at the publication on a standby.
	_, err = NewCombinedIterator(ctx, standby, slotGapConfig(table, opencdc.Position{}, false))
	var pgErr *pgconn.PgError
	is.True(errors.As(err, &pgErr))
	is.Equal(pgErr.Code, "25006") // read_only_sql_transaction

	// A slot on the standby (logical decoding there needs a standby snapshot
	// from the primary).
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				_, _ = primary.Exec(context.Background(), "SELECT pg_log_standby_snapshot()")
			}
		}
	}()
	_, err = standby.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", table)
	close(stop)
	is.NoErr(err)

	// A position at the slot's confirmed_flush_lsn: covered.
	at := slotIDConfirmed(ctx, t, standby, table)
	c := CDCConfig{
		LSN: at, SlotName: table, PublicationName: table,
		StartPosition: position.Position{Version: position.CurrentPositionVersion, Type: position.TypeCDC, LastLSN: at.String()},
	}
	res, err := resolveSlotIdentity(ctx, standby, c, server)
	is.NoErr(err)
	is.Equal(res.outcome, identityCovered)

	// Another client advances the standby's slot past a change.
	slotGapInsert(ctx, t, primary, table, "lost")
	unverifiableReplayed(ctx, t, primary, standby)
	var replayed pglogrepl.LSN
	is.NoErr(standby.QueryRow(ctx, "SELECT pg_last_wal_replay_lsn()").Scan(&replayed))
	_, err = standby.Exec(ctx, "SELECT pg_replication_slot_advance($1, $2)", table, replayed)
	is.NoErr(err)
	is.True(slotIDConfirmed(ctx, t, standby, table) > at)

	_, err = resolveSlotIdentity(ctx, standby, c, server)
	is.Equal(CodeOf(err), CodeSlotIdentityUnverifiable)
	t.Logf("standby %d: %v", server.Version, err)

	opt := c
	opt.AllowUnverifiedSlot = true
	res, err = resolveSlotIdentity(ctx, standby, opt, server)
	is.NoErr(err)
	is.Equal(res.outcome, identityUnsupported)
}

// unverifiableReplayed waits until the standby replayed the primary's WAL.
func unverifiableReplayed(ctx context.Context, t *testing.T, primary, standby *pgxpool.Pool) {
	t.Helper()
	var end pglogrepl.LSN
	if err := primary.QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&end); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var r pglogrepl.LSN
		if err := standby.QueryRow(ctx, "SELECT pg_last_wal_replay_lsn()").Scan(&r); err != nil {
			t.Fatal(err)
		}
		if r >= end {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the standby did not replay")
		}
	}
}
