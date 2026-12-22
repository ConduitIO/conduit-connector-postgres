// Copyright © 2024 Meroxa, Inc.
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

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/matryer/is"
)

// Cleanup with nothing to clean is not an error: names that are empty, a slot
// or a publication that does not exist.
func Test_Cleanup_NothingToDrop(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	for _, c := range []CleanupConfig{
		{URL: test.RepmgrConnString, OwnerID: "c"},
		{URL: test.RepmgrConnString, OwnerID: "c", SlotName: "conduitslot_missing", PublicationName: "conduitpub_missing"},
	} {
		is.NoErr(Cleanup(ctx, c))
	}
}

// ownedSlot runs a CDC iterator as connector owner on a fresh start, so it
// creates slot and publication (both named table), stamps the slot and
// stops. The slot then carries owner's mark and the publication its tag.
func ownedSlot(ctx context.Context, t *testing.T, url, table, owner string) {
	t.Helper()
	is := is.New(t)
	pool := test.ConnectPool(ctx, t, url)
	i, err := NewCDCIterator(ctx, pool, CDCConfig{
		Tables: []string{table}, TableKeys: map[string]string{table: "id"},
		PublicationName: table, SlotName: table, BatchSize: 2, OwnerID: owner,
	})
	is.NoErr(err)
	is.NoErr(i.StartSubscriber(ctx))
	waitForTest(t, "stream started", i.subscriberReady)
	is.NoErr(i.Teardown(ctx))
}

func slotCount(ctx context.Context, t *testing.T, url, slot string) int {
	t.Helper()
	conn := test.ConnectSimple(ctx, t, url)
	var n int
	is.New(t).NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&n))
	return n
}

func publicationCount(ctx context.Context, t *testing.T, url, pub string) int {
	t.Helper()
	conn := test.ConnectSimple(ctx, t, url)
	var n int
	is.New(t).NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_publication WHERE pubname=$1", pub).Scan(&n))
	return n
}

// The slot and the publication a connector created are dropped when it is
// deleted (in a database of its own, so no other slot keeps the publication).
func Test_Cleanup_OwnSlotAndPublication_Dropped(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, test.ConnectSimple(ctx, t, url))
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	ownedSlot(ctx, t, url, table, "conn-a")

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, SlotName: table, PublicationName: table, OwnerID: "conn-a"}))
	is.Equal(slotCount(ctx, t, url, table), 0)
	is.Equal(publicationCount(ctx, t, url, table), 0)
}

// Another connector's delete keeps both (#557).
func Test_Cleanup_OtherConnectorsSlot_Kept(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, test.ConnectSimple(ctx, t, url))
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	ownedSlot(ctx, t, url, table, "conn-a")

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, SlotName: table, PublicationName: table, OwnerID: "conn-b"}))
	is.Equal(slotCount(ctx, t, url, table), 1)
	is.Equal(publicationCount(ctx, t, url, table), 1)
	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, SlotName: table, PublicationName: table})) // no connector ID
	is.Equal(slotCount(ctx, t, url, table), 1)
}

// A slot and publication created by hand (or by a connector version before
// v0.28.5) are kept (#557).
func Test_Cleanup_ForeignSlot_Kept(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, table, []string{table})
	test.CreateReplicationSlot(t, conn, table)

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table, OwnerID: "conn-a"}))
	is.Equal(slotCount(ctx, t, test.RepmgrConnString, table), 1)
	is.Equal(publicationCount(ctx, t, test.RepmgrConnString, table), 1)
}

// A delete that carries no connector ID (an embedder, or an older host) keeps
// a slot created by hand or by a connector version before v0.28.5. Such a
// slot holds no owner mark, so its owner reads as "", and with no ID this
// connector's tag is "" as well: only the mine == "" half of the guard tells
// them apart (review F2 on #558).
func Test_Cleanup_NoConnectorID_UnmarkedSlot_Kept(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, table, []string{table})
	test.CreateReplicationSlot(t, conn, table)

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table}))
	is.Equal(slotCount(ctx, t, test.RepmgrConnString, table), 1)
	is.Equal(publicationCount(ctx, t, test.RepmgrConnString, table), 1)
}

// A publication this connector did not create is kept even when no slot is
// left that could use it (#557).
func Test_Cleanup_ForeignPublication_Kept(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	conn := test.ConnectSimple(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, table, []string{table})
	t.Cleanup(func() { _ = forceCleanup(context.Background(), CleanupConfig{URL: url, PublicationName: table}) })

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, PublicationName: table, OwnerID: "conn-a"}))
	is.Equal(publicationCount(ctx, t, url, table), 1)
}

// The connector's own publication is kept while any logical slot remains in
// the database: that slot may stream from it (#557).
func Test_Cleanup_PublicationWithOtherSlot_Kept(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	conn := test.ConnectSimple(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	ownedSlot(ctx, t, url, table, "conn-a")
	other := table + "_other"
	test.CreateReplicationSlot(t, conn, other)

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, SlotName: table, PublicationName: table, OwnerID: "conn-a"}))
	is.Equal(slotCount(ctx, t, url, table), 0) // its own slot goes
	is.Equal(publicationCount(ctx, t, url, table), 1)
}

// holdSlot starts replication on slot over its own connection, so the slot has
// an active walsender, and returns that walsender's pid.
func holdSlot(ctx context.Context, t *testing.T, slot, pub string) (rc *pgconn.PgConn, pid int32) {
	t.Helper()
	return holdSlotAt(ctx, t, test.RepmgrConnString, slot, pub)
}

// holdSlotAt is holdSlot in the database of url.
func holdSlotAt(ctx context.Context, t *testing.T, url, slot, pub string) (rc *pgconn.PgConn, pid int32) {
	t.Helper()
	is := is.New(t)
	cfg, err := pgconn.ParseConfig(url)
	is.NoErr(err)
	cfg.RuntimeParams["replication"] = "database"
	rc, err = pgconn.ConnectConfig(ctx, cfg)
	is.NoErr(err)
	t.Cleanup(func() { _ = rc.Close(context.Background()) })
	is.NoErr(pglogrepl.StartReplication(ctx, rc, slot, 0, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", pub)},
	}))
	conn := test.ConnectSimple(ctx, t, url)
	is.NoErr(conn.QueryRow(ctx, "SELECT active_pid FROM pg_replication_slots WHERE slot_name=$1 AND active", slot).Scan(&pid))
	return rc, pid
}

// execProgram runs cmd on the Postgres server through COPY ... TO PROGRAM (the
// test role is a superuser). COPY writes payload to the program's stdin and
// fails with "could not close pipe to external command: Broken pipe" when the
// program exits before reading it, after the program has already run. A short
// command like kill does exactly that under load (CI hit it, 68 of 3200 runs
// in a loaded reproduction), so the command is followed by a cat that drains
// stdin and the reported error means the command itself failed. The shell's
// exit status is the command's, not cat's: `cmd; cat >/dev/null` would report
// cat's status and turn a failed kill into a silent success.
func execProgram(ctx context.Context, conn *pgx.Conn, cmd, payload string) error {
	_, err := conn.Exec(ctx, fmt.Sprintf("COPY (SELECT %s) TO PROGRAM '%s; rc=$?; cat >/dev/null; exit $rc'", payload, cmd))
	return err
}

// signalBackend sends sig to a Postgres backend from inside the server.
// SIGSTOP on a walsender holds its slot for as long as the test wants: a
// SIGTERM stays pending until SIGCONT, which makes "pg_terminate_backend has
// returned but the backend has not exited yet" deterministic instead of a few
// milliseconds wide.
//
// A backend left stopped is not only this test's problem: DROP DATABASE waits
// for every backend in the cluster to absorb a signal barrier, so one stopped
// walsender hangs any other package's DROP DATABASE until the test timeout.
// Callers register the matching CONT (contBackend) before the first STOP.
func signalBackend(ctx context.Context, t *testing.T, conn *pgx.Conn, sig string, pid int32) {
	t.Helper()
	if err := execProgram(ctx, conn, fmt.Sprintf("kill -%s %d", sig, pid), "1"); err != nil {
		t.Fatalf("kill -%s %d: %v", sig, pid, err)
	}
}

// contBackend resumes pid. It is idempotent (kill -CONT on a running or dead
// pid is harmless) and bounded, so it is safe in a t.Cleanup on any path.
func contBackend(conn *pgx.Conn, pid int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = execProgram(ctx, conn, fmt.Sprintf("kill -CONT %d", pid), "1")
}

// A program that exits without reading its input must not fail the helper.
// With 1 MiB of input the unfixed COPY hits EPIPE every time, not 2% of runs.
func Test_execProgram_ProgramIgnoresStdin(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	is.NoErr(execProgram(ctx, conn, "true", "repeat('x', 1048576)"))
}

// A failing command must surface as an error, not be swallowed by the drain.
// Without this, a SIGSTOP that never reached the walsender would leave
// Test_Cleanup_SlotStillHeld_FailsNamingHolder green without exercising its race.
func Test_execProgram_FailingCommandErrors(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	is.True(execProgram(ctx, conn, "exit 3", "1") != nil)
	is.True(execProgram(ctx, conn, "kill -STOP 999999", "1") != nil)
	is.NoErr(execProgram(ctx, conn, "true", "1"))
}

// Test_Cleanup_WaitsForOwnHolderToRelease: the walsender of the deleted
// connector's own stream can still hold its slot for a moment after the stop.
// Cleanup waits for it to let go (it never terminates it), then proves and
// drops the slot. Without the wait the slot is active, cannot be peeked, and
// is kept.
func Test_Cleanup_WaitsForOwnHolderToRelease(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, test.ConnectSimple(ctx, t, url))
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: table, PublicationName: table})
	})
	ownedSlot(ctx, t, url, table, "conn-a")

	rc, _ := holdSlotAt(ctx, t, url, table, table)
	released := make(chan struct{})
	go func() {
		defer close(released)
		time.Sleep(1500 * time.Millisecond)
		_ = rc.Close(context.Background())
	}()
	t.Cleanup(func() { <-released })

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: url, SlotName: table, PublicationName: table, OwnerID: "conn-a"}))
	is.Equal(slotCount(ctx, t, url, table), 0)
}

// Test_Cleanup_ActiveHolder_NotTerminated: a slot another connection streams
// from is kept, and that connection is not terminated (#557: before, Cleanup
// ran pg_terminate_backend on whoever held the slot, which could be another
// source sharing the slot name).
func Test_Cleanup_ActiveHolder_NotTerminated(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, table, []string{table})
	test.CreateReplicationSlot(t, conn, table)
	_, pid := holdSlot(ctx, t, table, table)

	is.NoErr(Cleanup(ctx, CleanupConfig{URL: test.RepmgrConnString, SlotName: table, PublicationName: table, OwnerID: "conn-a"}))
	var holder int32
	is.NoErr(conn.QueryRow(ctx, "SELECT coalesce(active_pid, 0) FROM pg_replication_slots WHERE slot_name=$1", table).Scan(&holder))
	is.Equal(holder, pid) // still held by the same walsender
}

// A slot that stays held past the timeout is not dropped and the error names the
// slot and the pid that holds it, so the operator knows WAL is still retained.
func Test_Cleanup_SlotStillHeld_FailsNamingHolder(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	ctrl := test.ConnectSimple(ctx, t, test.RepmgrConnString)

	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, "conduitpub_held", []string{table})
	test.CreateReplicationSlot(t, conn, "conduitslot_held")
	_, pid := holdSlot(ctx, t, "conduitslot_held", "conduitpub_held")

	// Registered before the STOP so no failure path leaves the walsender
	// stopped; it then dies and the slot cleanup drops the slot.
	t.Cleanup(func() { contBackend(ctrl, pid) })
	signalBackend(ctx, t, ctrl, "STOP", pid)
	_, err := ctrl.Exec(ctx, "SELECT pg_terminate_backend($1)", pid)
	is.NoErr(err)

	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	err = waitSlotReleased(ctx, pool, "conduitslot_held", 300*time.Millisecond)
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), `"conduitslot_held"`))
	is.True(strings.Contains(err.Error(), fmt.Sprintf("pid %d", pid)))
}

// A caller that gives up first is told so, not that a 10s timeout passed.
func Test_waitSlotReleased_CallerCancel(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, "conduitpub_cancel", []string{table})
	test.CreateReplicationSlot(t, conn, "conduitslot_cancel")
	holdSlot(ctx, t, "conduitslot_cancel", "conduitpub_cancel")

	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	cctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	err := waitSlotReleased(cctx, pool, "conduitslot_cancel", 10*time.Second)
	is.True(errors.Is(err, context.DeadlineExceeded))
	is.True(strings.Contains(err.Error(), "canceled while waiting"))
	is.True(!strings.Contains(err.Error(), "after 10s"))
}
