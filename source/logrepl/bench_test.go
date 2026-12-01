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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/schema"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// benchmarkRelation mirrors the v021-cdc-parity workload row shape exactly:
// `id bigint PRIMARY KEY, payload text NOT NULL` (see
// conduit/benchi/v021-cdc-parity/infra/init.sql). The parity benchmark is the
// throughput target this benchmark guards, so its schema is authoritative.
func benchmarkRelation() *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID:   42,
		Namespace:    "public",
		RelationName: "bench_source_0",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			{Name: "payload", DataType: pgtype.TextOID},
		},
	}
}

func benchmarkInsertTuple() *pglogrepl.TupleData {
	return &pglogrepl.TupleData{
		Columns: []*pglogrepl.TupleDataColumn{
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("9223372036854775807")},
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")},
		},
	}
}

// BenchmarkRelationSetValues profiles the WAL-tuple -> map[string]any decode,
// the innermost per-column loop, on the parity row shape.
func BenchmarkRelationSetValues(b *testing.B) {
	rs := internal.NewRelationSet()
	rs.Add(benchmarkRelation())
	tuple := benchmarkInsertTuple()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		values, _, err := rs.Values(42, tuple)
		if err != nil {
			b.Fatal(err)
		}
		if len(values) != 2 {
			b.Fatalf("got %d values, want 2", len(values))
		}
	}
}

// BenchmarkCDCHandlerHandleInsert profiles the full WAL-message -> opencdc.Record
// conversion for an INSERT (decode + position + key + payload + metadata) on the
// parity row shape.
func BenchmarkCDCHandlerHandleInsert(b *testing.B) {
	h := newBenchHandler()

	tuple := benchmarkInsertTuple()
	msg := &pglogrepl.InsertMessage{
		RelationID: 42,
		Tuple:      tuple,
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.handleInsert(ctx, msg, 0x1); err != nil {
			b.Fatal(err)
		}
		// Drop the accumulated record so the batch does not grow unbounded.
		h.recordBatch = h.recordBatch[:0]
	}
}

// BenchmarkCDCHandlerHandleUpdate profiles the UPDATE path (decode old+new,
// Before+After), which is the heaviest per-record path in the parity workload.
func BenchmarkCDCHandlerHandleUpdate(b *testing.B) {
	h := newBenchHandler()

	oldTuple := &pglogrepl.TupleData{
		Columns: []*pglogrepl.TupleDataColumn{
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy")},
		},
	}
	newTuple := &pglogrepl.TupleData{
		Columns: []*pglogrepl.TupleDataColumn{
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")},
		},
	}
	msg := &pglogrepl.UpdateMessage{
		RelationID:   42,
		OldTupleType: 'O',
		OldTuple:     oldTuple,
		NewTuple:     newTuple,
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.handleUpdate(ctx, msg, 0x1); err != nil {
			b.Fatal(err)
		}
		h.recordBatch = h.recordBatch[:0]
	}
}

// newBenchHandler builds a handler wired for the parity relation, with the
// drift machinery in its steady (already-decided) state.
func newBenchHandler() *CDCHandler {
	rs := internal.NewRelationSet()
	rs.Add(benchmarkRelation())
	return &CDCHandler{
		relationSet:        rs,
		tableKeys:          map[string]string{"bench_source_0": "id"},
		withAvroSchema:     false,
		batchSize:          1 << 30, // never flush inside the timed loop
		flushInterval:      time.Hour,
		recordBatch:        make([]opencdc.Record, 0, 1<<20),
		basePosition:       position.Position{Type: position.TypeCDC},
		schemaDriftPolicy:  SchemaDriftPolicyHalt,
		undecidedRelations: map[uint32]struct{}{},
		seenShapes:         map[uint32]map[string]*pglogrepl.RelationMessage{},
	}
}

// The two benchmarks below guard the per-record steps #473 removes from the CDC
// hot path. They use only symbols that exist on both sides of #473, so this
// file can be checked out onto the base commit to produce the "before" numbers:
//
//	go test ./source/logrepl/ -run '^$' -bench 'AvroSchemaPerRecord|PositionRoundTrip' -benchmem -count 10
//
// No database and no registry are involved: the schema service is the SDK's
// in-process one, and Ack's subscription is a zero value it only stores into.

// newAvroBenchHandler is newBenchHandler with Avro schemas on and a catalog
// that answers without I/O. NewCDCHandler is used rather than a struct literal
// so the handler has every map the Avro path writes to.
func newAvroBenchHandler(ctx context.Context, b *testing.B) *CDCHandler {
	b.Helper()
	rs := internal.NewRelationSet()
	rs.Add(benchmarkRelation())
	out := make(chan []opencdc.Record, 1)
	// A batch size large enough that nothing flushes inside the timed loop,
	// but small enough that NewCDCHandler's recordBatch pre-allocation stays
	// trivial: updateAvroSchema adds no records at all.
	h := NewCDCHandler(ctx, rs, map[string]string{"bench_source_0": "id"}, out, true,
		1<<16, time.Hour, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	h.loadNotNull = func(context.Context, uint32) (schema.NotNull, error) {
		return schema.NotNull{"id": true, "payload": false}, nil
	}
	return h
}

// BenchmarkAvroSchemaPerRecord profiles what every INSERT, UPDATE and DELETE
// pays for its Avro schemas while the relation has not changed — the
// updateAvroSchema call the profile attributes 8.6% of process CPU to. Before
// #473 that was two createSchema calls and two subject strings per record;
// after it, one map lookup.
func BenchmarkAvroSchemaPerRecord(b *testing.B) {
	ctx := context.Background()
	h := newAvroBenchHandler(ctx, b)
	rel, err := h.relationSet.Get(42)
	if err != nil {
		b.Fatal(err)
	}
	// Warm up as the relation's first change does, so this measures the steady
	// state rather than the first registration.
	if err := h.updateAvroSchema(ctx, rel); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.updateAvroSchema(ctx, rel); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPositionRoundTrip profiles the per-record position round trip: the
// source serializes a position onto the record, and the engine hands those
// bytes back to Ack once the record is durable — the ParseSDKPosition call the
// profile attributes 4.9% of process CPU to.
//
// Both halves are timed together because both happen exactly once per record,
// and because the marshal, which #473 does not touch, is what the saving has to
// be read against.
//
// It acks each position the instant it is built, which no production pipeline
// does; BenchmarkPositionRoundTripAtWindow holds the ack back by the distance
// arch-v2 actually runs at.
func BenchmarkPositionRoundTrip(b *testing.B) {
	ctx := context.Background()
	// A position as the CDC parity arm writes it: a change key, a transaction,
	// a slot identity and a WAL history.
	base := position.Position{
		Type:             position.TypeCDC,
		SlotIdentity:     "7f3c9a1b5e2d48760f1a3b5c7d9e0f2143658798a9bacbdceddfe0f102132435",
		SystemIdentifier: "7396118419123456789",
		Timeline:         1,
		LowKeyGapChecked: true,
	}
	rs := internal.NewRelationSet()
	rs.Add(benchmarkRelation())
	h := NewCDCHandler(ctx, rs, map[string]string{"bench_source_0": "id"},
		make(chan []opencdc.Record, 1), false, 1<<16, time.Hour, base, SchemaDriftPolicyHalt)

	commit := pglogrepl.LSN(0x16B3A10)
	var seq uint64
	h.changeKey = func() internal.ChangeKey {
		return internal.ChangeKey{CommitLSN: commit, Seq: seq}
	}
	h.txInfo = func() (uint32, time.Time) { return 4242, time.Unix(1_767_225_600, 0) }

	iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		seq++
		if err := iter.Ack(ctx, h.buildPosition(pglogrepl.LSN(0x16B3A00+i))); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPositionRoundTripAtWindow is BenchmarkPositionRoundTrip with the
// ack held back by a fixed number of emissions, which is the shape production
// runs in and the one BenchmarkPositionRoundTrip does not model: there every
// position is acked the instant it is built.
//
// On arch-v2 the distance between a record's emission and its plugin ack is
// the funnel's in-flight credit plus the persister's pending bundle — about
// 22,000 positions at saturation with the shipped defaults (ConduitIO/conduit
// docs/design-documents/20261130-cdc-position-encoding-and-the-ack-path.md,
// "The memo returns nothing"). The windows below straddle the 4096-entry bound
// the ack-position memo had: 1,000 is a pipeline slow enough to hit it, 22,000
// is the saturated one, which missed every time. Uses only symbols that exist
// on both sides of the memo's deletion, so the base commit produces the
// "before" numbers.
func BenchmarkPositionRoundTripAtWindow(b *testing.B) {
	for _, window := range []int{1000, 22000} {
		b.Run(fmt.Sprintf("window=%d", window), func(b *testing.B) {
			ctx := context.Background()
			base := position.Position{
				Type:             position.TypeCDC,
				SlotIdentity:     "7f3c9a1b5e2d48760f1a3b5c7d9e0f2143658798a9bacbdceddfe0f102132435",
				SystemIdentifier: "7396118419123456789",
				Timeline:         1,
				LowKeyGapChecked: true,
			}
			rs := internal.NewRelationSet()
			rs.Add(benchmarkRelation())
			h := NewCDCHandler(ctx, rs, map[string]string{"bench_source_0": "id"},
				make(chan []opencdc.Record, 1), false, 1<<16, time.Hour, base, SchemaDriftPolicyHalt)
			commit := pglogrepl.LSN(0x16B3A10)
			var seq uint64
			h.changeKey = func() internal.ChangeKey {
				return internal.ChangeKey{CommitLSN: commit, Seq: seq}
			}
			h.txInfo = func() (uint32, time.Time) { return 4242, time.Unix(1_767_225_600, 0) }
			iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

			// A ring of the positions emitted and not yet acked.
			ring := make([]opencdc.Position, window)
			lsn := pglogrepl.LSN(0x16B3A00)
			for i := range ring {
				seq++
				lsn++
				ring[i] = h.buildPosition(lsn)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				slot := i % window
				if err := iter.Ack(ctx, ring[slot]); err != nil {
					b.Fatal(err)
				}
				seq++
				lsn++
				ring[slot] = h.buildPosition(lsn)
			}
		})
	}
}

// benchSchemaHistory builds the SchemaHistory a pipeline over `tables` tables
// carries in every position: `versions` retained shapes per table, each a
// 64-character hash and a first-seen LSN, the shape position.HashColumnSet and
// the handler write (ConduitIO/conduit-connector-postgres#482).
func benchSchemaHistory(tables, versions int) position.SchemaHistories {
	h := make(position.SchemaHistories, tables)
	for t := range tables {
		vs := make([]position.SchemaVersion, versions)
		for v := range vs {
			vs[v] = position.SchemaVersion{
				ColumnSetHash: position.HashColumnSet([]position.ColumnIdentity{
					{Name: "id", DataType: 23, TypeModifier: -1},
					{Name: fmt.Sprintf("col_%d_%d", t, v), DataType: 25, TypeModifier: -1},
				}),
				FirstSeenLSN: formatLSN(pglogrepl.LSN(0x16B3A00 + t*100 + v)),
			}
		}
		h[fmt.Sprintf("public.bench_table_%02d", t)] = vs
	}
	return h
}

// BenchmarkAckSchemaHistoryTables measures CDCIterator.Ack on positions that
// carry a SchemaHistory of 1, 10 and 50 tables with 3 retained shapes each.
// Ack runs on the SDK's single runAck goroutine, so its per-call cost is the
// plugin's ack-rate ceiling, and the history is the part of the position that
// grows with the pipeline (ConduitIO/conduit-connector-postgres#482). The
// position size is reported as pos-bytes.
func BenchmarkAckSchemaHistoryTables(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			ctx := context.Background()
			base := position.Position{
				Type:             position.TypeCDC,
				SlotIdentity:     "7f3c9a1b5e2d48760f1a3b5c7d9e0f2143658798a9bacbdceddfe0f102132435",
				SystemIdentifier: "7396118419123456789",
				Timeline:         1,
				LowKeyGapChecked: true,
				SchemaHistory:    benchSchemaHistory(tables, 3),
			}
			rs := internal.NewRelationSet()
			rs.Add(benchmarkRelation())
			h := NewCDCHandler(ctx, rs, map[string]string{"bench_source_0": "id"},
				make(chan []opencdc.Record, 1), false, 1<<16, time.Hour, base, SchemaDriftPolicyHalt)
			commit := pglogrepl.LSN(0x16B3A10)
			var seq uint64
			h.changeKey = func() internal.ChangeKey {
				return internal.ChangeKey{CommitLSN: commit, Seq: seq}
			}
			h.txInfo = func() (uint32, time.Time) { return 4242, time.Unix(1_767_225_600, 0) }
			iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

			const ring = 256
			positions := make([]opencdc.Position, ring)
			for i := range positions {
				seq++
				positions[i] = h.buildPosition(pglogrepl.LSN(0x16B3A00 + i + 1))
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := iter.Ack(ctx, positions[i%ring]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(positions[0])), "pos-bytes")
		})
	}
}
