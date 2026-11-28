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
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/cchan"
	"github.com/conduitio/conduit-commons/opencdc"
	cschema "github.com/conduitio/conduit-commons/schema"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/schema"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/matryer/is"
)

// Regression tests for the Avro registration memo (#473).
//
// The memo exists to stop registerAvro running for every change of a relation
// whose schema has not moved. The one way it can corrupt data is by outliving
// a schema change and attaching the pre-change schema to a post-change record
// (invariant 6, the class of bug #436 and the describe_exec rationale in
// destination.go warn about). These tests are that invalidation, not the
// speedup: every subtest here fails if the memo survives something it must not.

var avroMemoRelationSeq atomic.Int64

// avroMemoColumns is the relation shape these tests start from.
func avroMemoColumns() []*pglogrepl.RelationMessageColumn {
	return []*pglogrepl.RelationMessageColumn{
		{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
		{Name: "i", DataType: pgtype.Int4OID},
	}
}

// newAvroMemoHandler returns a handler with Avro schemas on for a fresh
// two-column relation (id int8 key, i int4) under the given drift policy, with
// every createSchema call recorded.
//
// The relation name is unique per call, so the process-wide in-memory schema
// service never mixes subjects between tests.
func newAvroMemoHandler(ctx context.Context, t *testing.T, policy SchemaDriftPolicy) (
	h *CDCHandler, ch chan []opencdc.Record, name string, created *[]string, texts *[]string,
) {
	t.Helper()
	name = fmt.Sprintf("avro_memo_test_%d", avroMemoRelationSeq.Add(1))

	rs := internal.NewRelationSet()
	ch = make(chan []opencdc.Record, 4)
	h = NewCDCHandler(ctx, rs, map[string]string{name: "id"}, ch, true, 1, time.Hour,
		position.Position{}, policy)

	// The catalog answers for whatever columns the relation currently has:
	// id is the primary key, everything else is nullable (#326).
	h.loadNotNull = func(context.Context, uint32) (schema.NotNull, error) {
		rel, err := rs.Get(1)
		if err != nil {
			return nil, err
		}
		nn := make(schema.NotNull, len(rel.Columns))
		for _, c := range rel.Columns {
			nn[c.Name] = c.Name == "id"
		}
		return nn, nil
	}

	var subjects, bodies []string
	inner := h.createSchema
	h.createSchema = func(ctx context.Context, typ cschema.Type, subject string, b []byte) (cschema.Schema, error) {
		subjects = append(subjects, subject)
		bodies = append(bodies, string(b))
		return inner(ctx, typ, subject, b)
	}

	// The connector learns a relation from a Relation message, never from the
	// relation set alone: that is what arms the drift decision, and what the
	// memo's invalidation hangs off.
	h.handleRelation(&pglogrepl.RelationMessage{
		RelationID: 1, RelationName: name, Namespace: "public",
		ColumnNum: 2, Columns: avroMemoColumns(),
	})

	return h, ch, name, &subjects, &bodies
}

// relationWith returns a Relation message for the test relation with the given
// columns, as pgoutput sends after an ALTER TABLE.
func relationWith(name string, cols ...*pglogrepl.RelationMessageColumn) *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID: 1, RelationName: name, Namespace: "public",
		ColumnNum: uint16(len(cols)), Columns: cols, //nolint:gosec // test fixture
	}
}

func drain(t *testing.T, ch chan []opencdc.Record) []opencdc.Record {
	t.Helper()
	var out []opencdc.Record
	for {
		select {
		case recs := <-ch:
			out = append(out, recs...)
		default:
			return out
		}
	}
}

// TestCDCHandler_AvroRegistrationMemo is the regression test for the memo's
// invalidation. Each subtest names the way the memo could go stale.
func TestCDCHandler_AvroRegistrationMemo(t *testing.T) {
	ctx := context.Background()

	t.Run("an unchanged relation registers once, not once per record", func(t *testing.T) {
		is := is.New(t)
		h, _, _, created, _ := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)
		rel, err := h.relationSet.Get(1)
		is.NoErr(err)

		for range 50 {
			is.NoErr(h.updateAvroSchema(ctx, rel))
		}
		// Two subjects, once: _payload and _key. Before #473 this was 100.
		is.Equal(len(*created), 2)
		is.True(strings.HasSuffix((*created)[0], "_payload"))
		is.True(strings.HasSuffix((*created)[1], "_key"))
	})

	t.Run("a column type change registers the new schema, never the cached one", func(t *testing.T) {
		is := is.New(t)
		h, _, name, created, texts := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)
		rel, err := h.relationSet.Get(1)
		is.NoErr(err)
		is.NoErr(h.updateAvroSchema(ctx, rel))
		is.Equal(len(*created), 2)
		is.True(strings.Contains((*texts)[0], `"int"`)) // i is an int4

		// ALTER TABLE ... ALTER COLUMN i TYPE text. pgoutput sends a Relation
		// message before the first change decoded with the new shape.
		h.handleRelation(relationWith(name,
			&pglogrepl.RelationMessageColumn{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			&pglogrepl.RelationMessageColumn{Name: "i", DataType: pgtype.TextOID},
		))

		// The memo must not answer for the new shape.
		_, memoed := h.avroRegistered[1]
		is.True(!memoed)

		retyped, err := h.relationSet.Get(1)
		is.NoErr(err)
		is.NoErr(h.updateAvroSchema(ctx, retyped))
		is.Equal(len(*created), 4) // registered again
		is.True(strings.Contains((*texts)[2], `"string"`))
		is.True(!strings.Contains((*texts)[2], `"int"`)) // never the cached int schema
	})

	t.Run("a column type change still halts under the halt policy", func(t *testing.T) {
		is := is.New(t)
		h, ch, name, _, _ := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)

		// First change: decides and records the initial shape, emits a record.
		is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{
			RelationID: 1, Tuple: tuple(txt("1"), txt("7")),
		}, 0x10))
		recs := drain(t, ch)
		is.Equal(len(recs), 1)
		collection, err := recs[0].Metadata.GetCollection()
		is.NoErr(err)
		is.True(strings.Contains(collection, name))

		// ALTER COLUMN i TYPE text, then a change decoded with the new shape.
		h.handleRelation(relationWith(name,
			&pglogrepl.RelationMessageColumn{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			&pglogrepl.RelationMessageColumn{Name: "i", DataType: pgtype.TextOID},
		))
		is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{
			RelationID: 1, Tuple: tuple(txt("2"), txt("hello")),
		}, 0x20))

		// D4: the drift marker instead of the change. The data record is NOT
		// emitted — not under the old schema and not under the new one.
		recs = drain(t, ch)
		is.Equal(len(recs), 1)
		mp, err := position.ParseSDKPosition(recs[0].Position)
		is.NoErr(err)
		is.True(strings.Contains(mp.SchemaDriftMarker, name))
		is.True(recs[0].Payload.After == nil)

		// And the halt arms once the marker is acked, exactly as before #473.
		is.True(h.driftMarkerPending())
		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		is.NoErr(iter.Ack(ctx, recs[0].Position))
		_, open, err := cchan.ChanOut[struct{}](h.driftHaltCh).RecvTimeout(ctx, time.Second)
		is.NoErr(err)
		is.True(!open) // closed: the halt is armed
		is.True(h.driftHaltError() != nil)

		// A later change emits nothing at all (D4).
		is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{
			RelationID: 1, Tuple: tuple(txt("3"), txt("world")),
		}, 0x30))
		is.Equal(len(drain(t, ch)), 0)
	})

	t.Run("an evolve-accepted added column is registered, not served from the memo", func(t *testing.T) {
		is := is.New(t)
		h, ch, name, created, texts := newAvroMemoHandler(ctx, t, SchemaDriftPolicyEvolve)

		is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{
			RelationID: 1, Tuple: tuple(txt("1"), txt("7")),
		}, 0x10))
		is.Equal(len(drain(t, ch)), 1)
		is.Equal(len(*created), 2)

		// ALTER TABLE ... ADD COLUMN t text: additive, so evolve accepts it and
		// the change IS emitted — through the widened schema, which is only
		// right if the memo did not answer for it.
		h.handleRelation(relationWith(name,
			&pglogrepl.RelationMessageColumn{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			&pglogrepl.RelationMessageColumn{Name: "i", DataType: pgtype.Int4OID},
			&pglogrepl.RelationMessageColumn{Name: "t", DataType: pgtype.TextOID},
		))
		is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{
			RelationID: 1, Tuple: tuple(txt("2"), txt("8"), txt("added")),
		}, 0x20))

		recs := drain(t, ch)
		is.Equal(len(recs), 1)
		is.Equal(len(*created), 4) // re-registered for the new shape
		is.True(strings.Contains((*texts)[2], `"name":"t"`))

		// The record carries the new payload schema, which the old one is not.
		subject, err := recs[0].Metadata.GetPayloadSchemaSubject()
		is.NoErr(err)
		version, err := recs[0].Metadata.GetPayloadSchemaVersion()
		is.NoErr(err)
		is.Equal(subject, name+"_payload")
		is.Equal(version, 2) // the second version of the subject, not the first
	})

	t.Run("a dropped and recreated table does not reuse the memo", func(t *testing.T) {
		is := is.New(t)
		h, _, name, created, _ := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)
		rel, err := h.relationSet.Get(1)
		is.NoErr(err)
		is.NoErr(h.updateAvroSchema(ctx, rel))
		is.Equal(len(*created), 2)

		// DROP TABLE + CREATE TABLE: the same name, a new OID, so a new
		// relation ID, which the memo has no entry for.
		recreated := relationWith(name, avroMemoColumns()...)
		recreated.RelationID = 2
		h.relationSet.Update(recreated)
		is.NoErr(h.updateAvroSchema(ctx, recreated))
		is.Equal(len(*created), 4)
	})

	t.Run("the memo expires", func(t *testing.T) {
		is := is.New(t)
		h, _, _, created, _ := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)
		now := time.Now()
		h.now = func() time.Time { return now }
		rel, err := h.relationSet.Get(1)
		is.NoErr(err)

		is.NoErr(h.updateAvroSchema(ctx, rel))
		is.Equal(len(*created), 2)

		now = now.Add(avroRegistrationTTL - time.Second)
		is.NoErr(h.updateAvroSchema(ctx, rel))
		is.Equal(len(*created), 2) // still inside the window

		now = now.Add(2 * time.Second)
		is.NoErr(h.updateAvroSchema(ctx, rel))
		is.Equal(len(*created), 4) // re-registered on the registry's own cadence
	})

	t.Run("a failed registration leaves no claim behind", func(t *testing.T) {
		is := is.New(t)
		h, _, _, _, _ := newAvroMemoHandler(ctx, t, SchemaDriftPolicyHalt)
		rel, err := h.relationSet.Get(1)
		is.NoErr(err)
		is.NoErr(h.updateAvroSchema(ctx, rel))
		_, memoed := h.avroRegistered[1]
		is.True(memoed)

		// The registry starts rejecting the key subject: the pair is
		// half-updated, so nothing may claim it.
		inner := h.createSchema
		h.createSchema = func(ctx context.Context, typ cschema.Type, subject string, b []byte) (cschema.Schema, error) {
			if strings.HasSuffix(subject, "_key") {
				return cschema.Schema{}, errTestRegistryRejected
			}
			return inner(ctx, typ, subject, b)
		}
		// Force a registration: a new Relation message for the same shape.
		rel2, err := h.relationSet.Get(1)
		is.NoErr(err)
		h.handleRelation(rel2)
		is.True(h.updateAvroSchema(ctx, rel2) != nil)
		_, memoed = h.avroRegistered[1]
		is.True(!memoed)
	})
}

// testRegistryError is what a schema registry that refuses a subject returns.
var errTestRegistryRejected = testRegistryError{}

type testRegistryError struct{}

func (testRegistryError) Error() string { return "registry rejected the schema" }
