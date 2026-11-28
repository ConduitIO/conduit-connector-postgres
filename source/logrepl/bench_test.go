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

// The benchmark below guards the per-record Avro registration #473 removes from
// the CDC hot path. It uses only symbols that exist on both sides of this
// change, so this file can be checked out onto the base commit to produce the
// "before" numbers:
//
//	go test ./source/logrepl/ -run '^$' -bench AvroSchemaPerRecord -benchmem -count 10
//
// No database and no registry are involved: the schema service is the SDK's
// in-process one.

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
