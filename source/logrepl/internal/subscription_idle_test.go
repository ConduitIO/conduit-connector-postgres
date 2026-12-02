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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// TestSubscription_IdleIntervalsThenMessages: the receive loop reuses one
// deadline context per status interval (deadlineCtx). An interval that ends
// with no message must leave the loop alive, sending status updates, and the
// next message, in this interval or after another idle one, must arrive.
func TestSubscription_IdleIntervalsThenMessages(t *testing.T) {
	is := is.New(t)
	ctx, cancel := context.WithTimeout(test.Context(t), time.Minute)
	defer cancel()
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	table := test.SetupEmptyTestTable(ctx, t, pool)
	slot, pub := test.RandomIdentifier(t), test.RandomIdentifier(t)
	test.CreatePublication(t, pool, pub, []string{table})

	inserts := make(chan struct{}, 8)
	var sub *Subscription
	sub, err := CreateSubscription(ctx, pool, slot, pub, []string{table}, 0,
		func(_ context.Context, msg pglogrepl.Message, lsn pglogrepl.LSN) (pglogrepl.LSN, error) {
			// Ack what arrived at once, as a destination that wrote it would,
			// so the next status update has something to confirm.
			sub.Ack(lsn, ChangeKey{})
			if msg.Type() == pglogrepl.MessageTypeInsert {
				inserts <- struct{}{}
			}
			return lsn, nil
		})
	is.NoErr(err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", slot)
	})
	const interval = 300 * time.Millisecond
	sub.StatusTimeout = interval

	runErr := make(chan error, 1)
	go func() { runErr <- sub.Run(ctx) }()
	t.Cleanup(func() {
		tctx, tcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer tcancel()
		_ = sub.Teardown(tctx)
	})
	select {
	case <-sub.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("subscription did not become ready")
	}

	flushed := func() pglogrepl.LSN {
		var s string
		is.NoErr(pool.QueryRow(ctx,
			"SELECT coalesce(confirmed_flush_lsn::text, '0/0') FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&s))
		lsn, err := pglogrepl.ParseLSN(s)
		is.NoErr(err)
		return lsn
	}
	idle := func() {
		t.Helper()
		select {
		case err := <-runErr:
			t.Fatalf("Run returned while idle: %v", err)
		case <-time.After(4 * interval): // more than three status intervals
		}
	}
	insert := func(n int) {
		t.Helper()
		_, err := pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %q (key, column1) VALUES (convert_to('k%d', 'UTF8'), 'x')`, table, n))
		is.NoErr(err)
		select {
		case <-inserts:
		case err := <-runErr:
			t.Fatalf("Run returned before the insert arrived: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatalf("insert %d did not arrive within 2s", n)
		}
	}

	start := flushed()
	idle()
	insert(1)
	idle() // a status update inside this wait acks the insert
	afterFirst := flushed()
	is.True(afterFirst > start) // a status update was sent and Postgres confirmed it
	insert(2)
	idle()
	is.True(flushed() > afterFirst)
	select {
	case err := <-runErr:
		t.Fatalf("Run returned: %v", err)
	default:
	}
}
