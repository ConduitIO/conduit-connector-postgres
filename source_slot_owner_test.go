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

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

// Slot ownership (#557). Two sources on one database with the default
// logrepl.slotName (conduitslot) and logrepl.publicationName (conduitpub),
// each in its own database so the default names are this test's alone among
// the databases a run uses at once (slot names are cluster-wide, so the
// tests in this file do not run in parallel).

// slotOwnerSource is one source of these tests: its Conduit connector ID, the
// config Conduit passes it, and the source once opened.
type slotOwnerSource struct {
	id  string
	cfg config.Config
	src sdk.Source
	// pos is the last acked position, which Conduit opens the source with.
	pos opencdc.Position
	// buf holds records read but not returned yet (ReadN can return more
	// than asked for when a batch holds more).
	buf []opencdc.Record
}

func newSlotOwnerSource(url, table, id string, extra ...string) *slotOwnerSource {
	cfg := config.Config{
		"url": url, "tables": table, "snapshotMode": "never", "cdcMode": "logrepl",
		"logrepl.withAvroSchema": "false",
	}
	for i := 0; i+1 < len(extra); i += 2 {
		cfg[extra[i]] = extra[i+1]
	}
	return &slotOwnerSource{id: id, cfg: cfg}
}

func (s *slotOwnerSource) ctx(ctx context.Context) context.Context {
	return test.WithConnectorID(ctx, s.id)
}

// open opens the source as Conduit does: at its last acked position, none
// before the first ack.
func (s *slotOwnerSource) open(ctx context.Context, t *testing.T) error {
	t.Helper()
	is := is.New(t)
	s.src = NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, s.cfg, s.src.Config(), Connector.NewSpecification().SourceParams))
	return s.src.Open(s.ctx(ctx), s.pos)
}

// openFirst is open for the connector's first start: Conduit calls
// LifecycleOnCreated on the plugin before it opens it.
func (s *slotOwnerSource) openFirst(ctx context.Context, t *testing.T) error {
	t.Helper()
	is := is.New(t)
	s.src = NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, s.cfg, s.src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(s.src.LifecycleOnCreated(s.ctx(ctx), s.cfg))
	return s.src.Open(s.ctx(ctx), s.pos)
}

func (s *slotOwnerSource) teardown(ctx context.Context, t *testing.T) {
	t.Helper()
	if s.src != nil {
		is.New(t).NoErr(s.src.Teardown(s.ctx(ctx)))
		s.src, s.buf = nil, nil
	}
}

// remove is Conduit deleting the connector.
func (s *slotOwnerSource) remove(ctx context.Context, t *testing.T) {
	t.Helper()
	is.New(t).NoErr(NewSource().LifecycleOnDeleted(s.ctx(ctx), s.cfg))
}

// readOne reads and acks the next record and returns its id.
func (s *slotOwnerSource) readOne(ctx context.Context, t *testing.T) any {
	t.Helper()
	if len(s.buf) == 0 {
		s.buf = readNThroughMiddleware(s.ctx(ctx), t, s.src, 1)
	}
	r := s.buf[0]
	s.buf = s.buf[1:]
	is.New(t).NoErr(s.src.Ack(s.ctx(ctx), r.Position))
	s.pos = r.Position
	return r.Payload.After.(opencdc.StructuredData)["id"]
}

func slotExists(ctx context.Context, t *testing.T, conn *pgx.Conn, slot string) bool {
	t.Helper()
	var n int
	is.New(t).NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&n))
	return n == 1
}

func publicationExists(ctx context.Context, t *testing.T, conn *pgx.Conn, pub string) bool {
	t.Helper()
	var n int
	is.New(t).NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM pg_publication WHERE pubname = $1", pub).Scan(&n))
	return n == 1
}

// slotOwnerSetup creates a database with one table and returns its URL, a
// connection to it and the table.
func slotOwnerSetup(ctx context.Context, t *testing.T) (string, *pgx.Conn, string) {
	t.Helper()
	// Slot names are shared by every database of the server: a conduitslot
	// left elsewhere (another test, another run) would refuse these sources
	// for the wrong reason.
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	var stray string
	err := admin.QueryRow(ctx, "SELECT coalesce(string_agg(slot_type||' in '||coalesce(database, '-')||' plugin '||coalesce(plugin, '-'), ', '), '') FROM pg_replication_slots WHERE slot_name = 'conduitslot'").Scan(&stray)
	is.New(t).NoErr(err)
	if stray != "" {
		t.Fatalf("a replication slot conduitslot already exists (%s): drop it before running this test", stray)
	}
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	conn := test.ConnectSimple(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), logrepl.CleanupConfig{URL: url, SlotName: "conduitslot", PublicationName: "conduitpub"})
	})
	return url, conn, table
}

func insertRow(ctx context.Context, t *testing.T, conn *pgx.Conn, table string, id int) {
	t.Helper()
	_, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, key) VALUES (%d, 'k%d')", table, id, id))
	is.New(t).NoErr(err)
}

// A second source with the default slot name refuses to start, whether the
// first source is streaming from the slot or stopped. Before #557 it took the
// stopped source's slot over (and consumed its changes), and against a
// streaming one it opened and failed only once its stream started.
func TestSlotOwner_TwoSourcesDefaultSlot_SecondRefused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(context.Background(), t) })
	insertRow(ctx, t, conn, table, 1)
	is.Equal(a.readOne(ctx, t), int64(1))

	b := newSlotOwnerSource(url, table, "pipeline-b:pg")
	err := b.open(ctx, t)
	b.teardown(ctx, t)
	is.True(err != nil) // the first source streams from conduitslot
	is.Equal(logrepl.CodeOf(err), logrepl.CodeSlotOwnedElsewhere)

	a.teardown(ctx, t)
	err = b.open(ctx, t)
	b.teardown(ctx, t)
	is.True(err != nil) // stopped, the slot is still the first source's
	is.Equal(logrepl.CodeOf(err), logrepl.CodeSlotOwnedElsewhere)

	// The first source resumes from its position, unaffected.
	insertRow(ctx, t, conn, table, 2)
	is.NoErr(a.open(ctx, t))
	is.Equal(a.readOne(ctx, t), int64(2))
}

// Deleting the second source never drops the first source's slot or
// publication: not while the first streams (before #557 its walsender was
// terminated and the slot dropped), and not while it is stopped. Deleting the
// first source then drops both.
func TestSlotOwner_DeleteSecondSource_KeepsFirstSlot(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(context.Background(), t) })
	insertRow(ctx, t, conn, table, 1)
	is.Equal(a.readOne(ctx, t), int64(1))

	// Conduit records the second source and fails its start; then the
	// second source is deleted while the first streams.
	b := newSlotOwnerSource(url, table, "pipeline-b:pg")
	_ = b.open(ctx, t)
	b.teardown(ctx, t)
	b.remove(ctx, t)
	is.True(slotExists(ctx, t, conn, "conduitslot"))
	is.True(publicationExists(ctx, t, conn, "conduitpub"))
	insertRow(ctx, t, conn, table, 2)
	is.Equal(a.readOne(ctx, t), int64(2)) // still streaming

	// The first source stops; the second is deleted again.
	a.teardown(ctx, t)
	b.remove(ctx, t)
	is.True(slotExists(ctx, t, conn, "conduitslot"))
	is.True(publicationExists(ctx, t, conn, "conduitpub"))

	// A change made while both are stopped is delivered to the first source.
	insertRow(ctx, t, conn, table, 3)
	is.NoErr(a.open(ctx, t))
	is.Equal(a.readOne(ctx, t), int64(3))
	a.teardown(ctx, t)

	// Deleting the first source drops what it created.
	a.remove(ctx, t)
	is.True(!slotExists(ctx, t, conn, "conduitslot"))
	is.True(!publicationExists(ctx, t, conn, "conduitpub"))
}

// logrepl.allowSlotTakeover takes a slot over on purpose: once with the
// setting, after which the slot carries the new source's owner mark, so it
// starts again without it, and the source it was taken from can no longer
// delete it.
func TestSlotOwner_AllowSlotTakeover(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	insertRow(ctx, t, conn, table, 1)
	is.Equal(a.readOne(ctx, t), int64(1))
	a.teardown(ctx, t)

	b := newSlotOwnerSource(url, table, "pipeline-b:pg", "logrepl.allowSlotTakeover", "true")
	is.NoErr(b.open(ctx, t))
	t.Cleanup(func() { b.teardown(context.Background(), t) })
	insertRow(ctx, t, conn, table, 2)
	// The taken-over slot can still hold what the first source received
	// last; the new change follows it.
	got := b.readOne(ctx, t)
	if got == int64(1) {
		got = b.readOne(ctx, t)
	}
	is.Equal(got, int64(2))
	b.teardown(ctx, t)

	delete(b.cfg, "logrepl.allowSlotTakeover")
	is.NoErr(b.open(ctx, t)) // its own slot now
	b.teardown(ctx, t)

	a.remove(ctx, t)
	is.True(slotExists(ctx, t, conn, "conduitslot"))
	b.remove(ctx, t)
	is.True(!slotExists(ctx, t, conn, "conduitslot"))
}

// A slot this source created in a start that saved no position (it stopped
// before the first ack) is its own: the next fresh start uses it.
func TestSlotOwner_OwnSlotWithoutPosition_Used(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	a.teardown(ctx, t)
	is.True(slotExists(ctx, t, conn, "conduitslot"))

	insertRow(ctx, t, conn, table, 1)
	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(context.Background(), t) })
	is.Equal(a.readOne(ctx, t), int64(1))
}

// The owner mark written when the stream stops keeps the slot provable after
// records were acked past the last beacon (a stop while changes flow), so the
// delete drops it.
func TestSlotOwner_DeleteAfterBusyStop_DropsOwnSlot(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	insertRow(ctx, t, conn, table, 1)
	is.Equal(a.readOne(ctx, t), int64(1))
	time.Sleep(1500 * time.Millisecond) // idle: a beacon is written and received
	_, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, key) SELECT g, 'k' FROM generate_series(2, 200) g", table))
	is.NoErr(err)
	recs := readNThroughMiddleware(a.ctx(ctx), t, a.src, 199)
	for _, r := range recs {
		is.NoErr(a.src.Ack(a.ctx(ctx), r.Position))
	}
	a.teardown(ctx, t) // at once: the acks are past the last beacon
	a.remove(ctx, t)
	is.True(!slotExists(ctx, t, conn, "conduitslot"))
}

// A source with a saved position whose logrepl.slotName is changed to another
// source's slot is refused, even though the slot has not moved past its
// position (the identity check alone accepts that slot, review F3 on #558).
// logrepl.allowSlotTakeover still overrides it.
func TestSlotOwner_ResumeOnOtherSourcesSlot_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), logrepl.CleanupConfig{URL: url, SlotName: "conduitslot_b"})
	})

	// B's slot is created first and B streams from it, so its confirmed
	// position is behind anything A acks later.
	b := newSlotOwnerSource(url, table, "pipeline-b:pg", "logrepl.slotName", "conduitslot_b")
	is.NoErr(b.open(ctx, t))
	insertRow(ctx, t, conn, table, 1)
	_ = readNThroughMiddleware(b.ctx(ctx), t, b.src, 1) // streaming; not acked
	b.teardown(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	insertRow(ctx, t, conn, table, 2)
	is.Equal(a.readOne(ctx, t), int64(2))
	a.teardown(ctx, t)

	a.cfg["logrepl.slotName"] = "conduitslot_b"
	err := a.open(ctx, t)
	a.teardown(ctx, t)
	is.True(err != nil) // before: A resumed on B's slot and consumed B's changes
	is.Equal(logrepl.CodeOf(err), logrepl.CodeSlotOwnedElsewhere)

	a.cfg["logrepl.allowSlotTakeover"] = "true"
	is.NoErr(a.open(ctx, t))
	a.teardown(ctx, t)
}

// A source resumes on its own slot after a busy stop and after an idle one,
// with no setting: the owner marks it reads are its own.
func TestSlotOwner_ResumeOnOwnSlot_Accepted(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, table := slotOwnerSetup(ctx, t)

	a := newSlotOwnerSource(url, table, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(context.Background(), t) })
	for i := 1; i <= 3; i++ {
		insertRow(ctx, t, conn, table, i)
		is.Equal(a.readOne(ctx, t), int64(i))
		a.teardown(ctx, t)
		is.NoErr(a.open(ctx, t))
	}
	insertRow(ctx, t, conn, table, 4)
	is.Equal(a.readOne(ctx, t), int64(4))
}
