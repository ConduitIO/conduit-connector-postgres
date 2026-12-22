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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/matryer/is"
)

// What the idle advance and the beacons' r rely on (reportedPositions,
// Beacons.maybeRequest; #447 security review of 453669f): a keepalive's WAL
// end never passes the commit of a transaction the walsender has not
// finished sending, and reporting it as flushed makes Postgres send that
// transaction again.
//
// The walsender asks for a reply with a keepalive once wal_sender_timeout/2
// passed without one, also in the middle of sending a large transaction.
// Its WAL end is then sentPtr, the end of the last record decoding finished,
// which is the start of the commit record being replayed: the transaction's
// own commit LSN, never past it (observed on 13, 14, 15, 16, 17 and 18). A
// slot whose confirmed_flush_lsn is a transaction's commit LSN decodes that
// transaction again (Postgres skips only commits that start before it). So
// "every transaction committing before the keepalive's WAL end was sent"
// holds, and with every received record acked, reporting it loses nothing.
//
// The test drives that case with a raw client: one large transaction; once
// its first change arrived, nothing is read for wal_sender_timeout/2 after
// the walsender took the client's last reply, so the walsender, unable to
// finish the transaction into a full socket, sends its keepalive from inside
// it. That keepalive is checked, its WAL end is reported as flushed (what the
// connector does when everything it emitted is acked), and the connection is
// dropped without anything else (a crash). The slot must decode the whole
// transaction again.
//
// Outside that one stall the client replies at once to every keepalive that
// asks for a reply, as Subscription.handlePrimaryKeepaliveMessage does. It
// used to reply only on its own 6 second timer, checked when a message
// arrived. While the walsender was still decoding up to the transaction (slow
// in CI, where other packages write WAL to the same server), the keepalive at
// 5 seconds was the only message: it arrived before the timer ran out, no
// reply went out, and the walsender dropped the connection at
// wal_sender_timeout (unexpected EOF, #534).
func TestWalsender_KeepaliveInsideATransactionNeverPassesItsCommit(t *testing.T) {
	is := is.New(t)
	ctx, cancel := context.WithTimeout(test.Context(t), 3*time.Minute)
	defer cancel()
	pool := test.ConnectPool(ctx, t, test.RepmgrConnString)
	slot, table := beaconSlot(ctx, t, pool)
	// The walsender must not be able to put the whole transaction into the
	// socket and proxy buffers between it and the test: CI runners buffered
	// up to 13 MB of changes in 5 seconds, and all of 25 MB in 10 (#534).
	// Each 4000 byte JSON string is stored compressed in a few dozen bytes,
	// so the WAL stays small, but pgoutput sends it whole: about 160 MB.
	const rows = 40000
	_, err := pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %q (key, column7) SELECT convert_to('t' || g, 'UTF8'), to_json(repeat('x', 4000)) FROM generate_series(1, %d) g`, table, rows))
	is.NoErr(err)

	const walSenderTimeout = 20 * time.Second
	start := time.Now()
	w := startRawWalsender(ctx, t, slot, walSenderTimeout)
	defer w.conn.Close(context.Background())

	// Read up to the transaction's first change, replying to every keepalive
	// that asks for it.
	commit, first := w.readToFirstChange()
	changes := 1
	t.Logf("first change of the transaction (commit %s) after %s", commit, time.Since(start).Round(time.Millisecond))

	// Stop reading. Wait until the walsender took a reply sent now: it can
	// only take it after it sent the change above, so from then on it is
	// inside the transaction, and it cannot leave it while nothing is read.
	took := w.waitReplyTaken(pool, w.reply(1))
	t.Logf("the walsender took the reply after %s", time.Since(start).Round(time.Millisecond))
	// wal_sender_timeout/2 later it asks for a reply with a keepalive, from
	// inside the transaction. It drops the connection wal_sender_timeout
	// after it took the reply: the reply below goes out well before that.
	time.Sleep(time.Until(took.Add(walSenderTimeout / 2)))

	var flush pglogrepl.LSN
	for flush == 0 {
		switch typ, data := w.receive(); typ {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			flush = w.keepalive(data).ServerWALEnd
			if flush > commit {
				t.Fatalf("keepalive WAL end %s is past the commit %s of the transaction being sent (%d of %d changes received)",
					flush, commit, changes, rows)
			}
		case pglogrepl.XLogDataByteID:
			changes += w.countInsert(data, commit)
		}
	}
	t.Logf("keepalive inside the transaction (commit %s) after %d of %d changes, %s: %s",
		commit, changes, rows, time.Since(start).Round(time.Millisecond), flush)
	is.True(changes < rows) // still inside it

	// Report the keepalive's WAL end as flushed, then crash.
	w.reply(flush)
	// The walsender reads the reply when it next waits for the socket: keep
	// draining (and discarding) the stream until the slot took it.
	for deadline := time.Now().Add(60 * time.Second); confirmedFlush(ctx, t, pool, slot) != flush; {
		is.True(time.Now().Before(deadline))
		if typ, data := w.receive(); typ == pglogrepl.PrimaryKeepaliveMessageByteID && w.keepalive(data).ReplyRequested {
			w.reply(flush)
		}
	}
	is.NoErr(w.conn.Close(ctx))
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		s, err := ReadReplicationSlot(ctx, pool, slot)
		is.NoErr(err)
		if !s.Active {
			is.Equal(s.ConfirmedFlushLSN, flush)
			break
		}
		is.True(time.Now().Before(deadline))
	}

	// The slot sends the whole transaction again: replication restarted
	// from it begins with the same transaction's first change. pgoutput
	// without streaming never sends part of a transaction, so this is all of
	// it. (Counting the changes with pg_logical_slot_peek_binary_changes
	// stored all 160 MB of them in the server, which alone could take minutes
	// on a slow host.)
	again := startRawWalsender(ctx, t, slot, walSenderTimeout)
	defer again.conn.Close(context.Background())
	commitAgain, firstAgain := again.readToFirstChange()
	t.Logf("after reporting %s and crashing, replication starts again at the first change of the transaction (commit %s), %s",
		flush, commitAgain, time.Since(start).Round(time.Millisecond))
	is.Equal(commitAgain, commit)
	is.Equal(firstAgain, first)
}

// startRawWalsender starts pgoutput replication from slot (and the
// publication of the same name) on a connection of its own.
func startRawWalsender(ctx context.Context, t *testing.T, slot string, timeout time.Duration) rawWalsender {
	t.Helper()
	cfg, err := pgconn.ParseConfig(test.RepmgrConnString)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["replication"] = "database"
	cfg.RuntimeParams["wal_sender_timeout"] = fmt.Sprint(timeout.Milliseconds())
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := pglogrepl.StartReplication(ctx, conn, slot, 0, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", slot)},
	}); err != nil {
		conn.Close(context.Background())
		t.Fatal(err)
	}
	return rawWalsender{t: t, ctx: ctx, conn: conn, timeout: timeout}
}

// rawWalsender is the test's side of a replication connection, without the
// connector's Subscription in between.
type rawWalsender struct {
	t       *testing.T
	ctx     context.Context
	conn    *pgconn.PgConn
	timeout time.Duration // the connection's wal_sender_timeout
}

// reply sends a status update with flush as the written and flushed position
// (1 confirms nothing: a position below the slot's confirmed_flush_lsn is
// ignored) and returns its client time, which pg_stat_replication.reply_time
// shows once the walsender took it.
func (w rawWalsender) reply(flush pglogrepl.LSN) time.Time {
	w.t.Helper()
	at := time.Now().Truncate(time.Microsecond)
	if err := pglogrepl.SendStandbyStatusUpdate(w.ctx, w.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: flush, WALFlushPosition: flush, ClientTime: at,
	}); err != nil {
		w.t.Fatal(err)
	}
	return at
}

// receive returns the type and body of the next CopyData message.
func (w rawWalsender) receive() (byte, []byte) {
	w.t.Helper()
	// The walsender sends a keepalive at least every wal_sender_timeout/2.
	ctx, cancel := context.WithTimeout(w.ctx, 2*w.timeout)
	defer cancel()
	msg, err := w.conn.ReceiveMessage(ctx)
	if err != nil {
		w.t.Fatalf("receive message failed: %v", err)
	}
	cd, ok := msg.(*pgproto3.CopyData)
	if !ok {
		w.t.Fatalf("unexpected message %T", msg)
	}
	return cd.Data[0], cd.Data[1:]
}

func (w rawWalsender) keepalive(data []byte) pglogrepl.PrimaryKeepaliveMessage {
	w.t.Helper()
	k, err := pglogrepl.ParsePrimaryKeepaliveMessage(data)
	if err != nil {
		w.t.Fatal(err)
	}
	return k
}

func (w rawWalsender) logical(data []byte) pglogrepl.Message {
	w.t.Helper()
	x, err := pglogrepl.ParseXLogData(data)
	if err != nil {
		w.t.Fatal(err)
	}
	m, err := pglogrepl.Parse(x.WALData)
	if err != nil {
		w.t.Fatal(err)
	}
	return m
}

// countInsert returns 1 for an insert, and fails the test at the commit: the
// transaction with that commit LSN ended without a keepalive inside it.
func (w rawWalsender) countInsert(data []byte, commit pglogrepl.LSN) int {
	w.t.Helper()
	switch w.logical(data).(type) {
	case *pglogrepl.InsertMessage:
		return 1
	case *pglogrepl.CommitMessage:
		w.t.Fatalf("the transaction (commit %s) ended without a keepalive inside it", commit)
	}
	return 0
}

// readToFirstChange reads until the first change, replying at once to every
// keepalive that asks for a reply, and returns the commit LSN of the
// transaction the change belongs to and the change's key. Only the test
// table is published, so the first change is the test transaction's; the
// BEGIN before it carries its commit LSN (a BEGIN alone can be an empty
// transaction on 13 and 14).
//
// Replying on request is what Subscription.handlePrimaryKeepaliveMessage
// does. Replying on a timer checked between messages instead loses the
// connection while the walsender is still decoding: its keepalive is then the
// only message, and if it arrives before the timer runs out no reply goes out
// before wal_sender_timeout (#534).
func (w rawWalsender) readToFirstChange() (pglogrepl.LSN, string) {
	w.t.Helper()
	var commit pglogrepl.LSN
	for {
		typ, data := w.receive()
		if typ == pglogrepl.PrimaryKeepaliveMessageByteID {
			if w.keepalive(data).ReplyRequested {
				w.reply(1)
			}
			continue
		}
		if typ != pglogrepl.XLogDataByteID {
			continue
		}
		switch m := w.logical(data).(type) {
		case *pglogrepl.BeginMessage:
			commit = m.FinalLSN
		case *pglogrepl.InsertMessage:
			// The columns are id, then key.
			return commit, string(m.Tuple.Columns[1].Data)
		}
	}
}

// waitReplyTaken polls pg_stat_replication until the walsender took the
// status update sent at sent, and returns a time no earlier than when it took
// it.
func (w rawWalsender) waitReplyTaken(pool *pgxpool.Pool, sent time.Time) time.Time {
	w.t.Helper()
	for deadline := time.Now().Add(w.timeout / 2); ; time.Sleep(20 * time.Millisecond) {
		var at *time.Time
		if err := pool.QueryRow(w.ctx, `SELECT reply_time FROM pg_stat_replication WHERE pid = $1`, w.conn.PID()).Scan(&at); err != nil {
			w.t.Fatal(err)
		}
		if at != nil && !at.Before(sent) {
			return time.Now() // it took the reply before this poll returned
		}
		if time.Now().After(deadline) {
			w.t.Fatalf("the walsender did not take a status update within %s", w.timeout/2)
		}
	}
}
