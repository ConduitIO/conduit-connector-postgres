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

func Test_Cleanup(t *testing.T) {
	conn := test.ConnectSimple(context.Background(), t, test.RepmgrConnString)

	tests := []struct {
		desc  string
		setup func(t *testing.T)
		conf  CleanupConfig

		wantErr error
	}{
		{
			desc: "drops slot and pub",
			conf: CleanupConfig{
				URL:             test.RepmgrConnString,
				SlotName:        "conduitslot1",
				PublicationName: "conduitpub1",
			},
			setup: func(t *testing.T) {
				table := test.SetupTestTable(context.Background(), t, conn)
				test.CreatePublication(t, conn, "conduitpub1", []string{table})
				test.CreateReplicationSlot(t, conn, "conduitslot1")
			},
		},
		{
			desc: "drops pub slot unspecified",
			conf: CleanupConfig{
				URL:             test.RepmgrConnString,
				PublicationName: "conduitpub2",
			},
			setup: func(t *testing.T) {
				table := test.SetupTestTable(context.Background(), t, conn)
				test.CreatePublication(t, conn, "conduitpub2", []string{table})
			},
		},
		{
			desc: "drops slot pub unspecified",
			conf: CleanupConfig{
				URL:      test.RepmgrConnString,
				SlotName: "conduitslot3",
			},
			setup: func(t *testing.T) {
				test.CreateReplicationSlot(t, conn, "conduitslot3")
			},
		},
		{
			desc: "drops pub slot missing",
			conf: CleanupConfig{
				URL:             test.RepmgrConnString,
				SlotName:        "conduitslot4",
				PublicationName: "conduitpub4",
			},
			setup: func(t *testing.T) {
				table := test.SetupTestTable(context.Background(), t, conn)
				test.CreatePublication(t, conn, "conduitpub4", []string{table})
			},
			wantErr: errors.New(`replication slot "conduitslot4" does not exist`),
		},
		{
			desc: "drops slot, pub missing", // no op
			conf: CleanupConfig{
				URL:             test.RepmgrConnString,
				SlotName:        "conduitslot5",
				PublicationName: "conduitpub5",
			},
			setup: func(t *testing.T) {
				test.CreateReplicationSlot(t, conn, "conduitslot5")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			is := is.New(t)

			if tc.setup != nil {
				tc.setup(t)
			}

			err := Cleanup(context.Background(), tc.conf)

			if tc.wantErr != nil {
				is.True(strings.Contains(err.Error(), tc.wantErr.Error()))
			} else {
				is.NoErr(err)
			}
		})
	}
}

// holdSlot starts replication on slot over its own connection, so the slot has
// an active walsender, and returns that walsender's pid.
func holdSlot(ctx context.Context, t *testing.T, slot, pub string) (rc *pgconn.PgConn, pid int32) {
	t.Helper()
	is := is.New(t)
	cfg, err := pgconn.ParseConfig(test.RepmgrConnString)
	is.NoErr(err)
	cfg.RuntimeParams["replication"] = "database"
	rc, err = pgconn.ConnectConfig(ctx, cfg)
	is.NoErr(err)
	t.Cleanup(func() { _ = rc.Close(context.Background()) })
	is.NoErr(pglogrepl.StartReplication(ctx, rc, slot, 0, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", pub)},
	}))
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	is.NoErr(conn.QueryRow(ctx, "SELECT active_pid FROM pg_replication_slots WHERE slot_name=$1 AND active", slot).Scan(&pid))
	return rc, pid
}

// signalBackend sends sig to a Postgres backend from inside the server
// (COPY ... TO PROGRAM, the test role is a superuser). SIGSTOP on a walsender
// holds its slot for as long as the test wants: a SIGTERM stays pending until
// SIGCONT, which makes "pg_terminate_backend has returned but the backend has
// not exited yet" deterministic instead of a few milliseconds wide.
func signalBackend(ctx context.Context, t *testing.T, conn *pgx.Conn, sig string, pid int32) {
	t.Helper()
	_, err := conn.Exec(ctx, fmt.Sprintf("COPY (SELECT 1) TO PROGRAM 'kill -%s %d'", sig, pid))
	if err != nil {
		t.Fatalf("kill -%s %d: %v", sig, pid, err)
	}
}

// Test_Cleanup_TerminatesActiveSlotHolder: pg_terminate_backend returns before
// the walsender exits, so a drop issued right after it used to fail with
// "replication slot ... is active" and leave the slot behind. The walsender is
// stopped (SIGSTOP) so its SIGTERM stays pending for 2s, then continued;
// Cleanup has to wait for the slot to be released and then drop it.
func Test_Cleanup_TerminatesActiveSlotHolder(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	ctrl := test.ConnectSimple(ctx, t, test.RepmgrConnString)

	table := test.SetupTestTable(ctx, t, conn)
	test.CreatePublication(t, conn, "conduitpub_cleanup", []string{table})
	test.CreateReplicationSlot(t, conn, "conduitslot_cleanup")
	_, pid := holdSlot(ctx, t, "conduitslot_cleanup", "conduitpub_cleanup")

	resumed := make(chan struct{})
	// Registered before the STOP, and idempotent with the goroutine's CONT
	// (kill -CONT on a running or dead pid is harmless), so no failure path
	// leaves the walsender stopped.
	t.Cleanup(func() {
		<-resumed
		_, _ = ctrl.Exec(context.Background(), fmt.Sprintf("COPY (SELECT 1) TO PROGRAM 'kill -CONT %d'", pid))
	})
	signalBackend(ctx, t, ctrl, "STOP", pid)
	go func() {
		defer close(resumed)
		// Long enough that a slow runner still issues the unfixed drop while the
		// walsender is stopped, short enough to be well inside the 10s bound.
		time.Sleep(2 * time.Second)
		_, _ = ctrl.Exec(ctx, fmt.Sprintf("COPY (SELECT 1) TO PROGRAM 'kill -CONT %d'", pid))
	}()

	err := Cleanup(ctx, CleanupConfig{URL: test.RepmgrConnString, SlotName: "conduitslot_cleanup", PublicationName: "conduitpub_cleanup"})
	is.NoErr(err)

	var n int
	is.NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", "conduitslot_cleanup").Scan(&n))
	is.Equal(n, 0) // slot must be gone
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
	t.Cleanup(func() {
		_, _ = ctrl.Exec(context.Background(), fmt.Sprintf("COPY (SELECT 1) TO PROGRAM 'kill -CONT %d'", pid))
	})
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
