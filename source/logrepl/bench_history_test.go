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
	"github.com/jackc/pglogrepl"
)

// Benchmarks for #482 (docs/design-documents/20261130-compact-schema-history.md):
// what a position costs to build, serialize and ack at 1, 10 and 50 tables,
// with the history as the connector writes it in steady state.
//
// They are written so the same file measures the version 5 writer: check it out
// onto the v0.23.1 tag and change benchHistoryHash and benchHistoryLSN to the
// version 5 form (position.HashColumnSet, and an LSN as the writer stored it):
//
//	go test ./source/logrepl/ -run '^$' -bench CompactHistory -benchmem -count 10
//
// No database is involved. The table names are the ones the size test in
// ConduitIO/conduit#3448 uses (38 characters).

// benchHistoryHash is the hash form a steady-state entry holds.
func benchHistoryHash(cols []position.ColumnIdentity) string {
	return position.ShortHashColumnSet(cols)
}

// benchHistoryLSN is the first-seen LSN a steady-state entry holds. Version 6
// writes none; version 5 wrote the LSN of the deciding change.
const benchHistoryLSN = ""

func benchSteadyHistory(tables int) position.SchemaHistories {
	h := make(position.SchemaHistories, tables)
	for i := range tables {
		h[fmt.Sprintf("public.some_reasonably_named_table_%03d", i)] = []position.SchemaVersion{{
			ColumnSetHash: benchHistoryHash([]position.ColumnIdentity{
				{Name: "id", DataType: 23, TypeModifier: -1},
				{Name: fmt.Sprintf("col_%d", i), DataType: 25, TypeModifier: -1},
			}),
			FirstSeenLSN: benchHistoryLSN,
		}}
	}
	return h
}

func newCompactBenchHandler(tables int) *CDCHandler {
	rs := internal.NewRelationSet()
	rs.Add(benchmarkRelation())
	base := position.Position{
		Type:             position.TypeCDC,
		SlotIdentity:     "7f3c9a1b5e2d48760f1a3b5c7d9e0f2143658798a9bacbdceddfe0f102132435",
		SystemIdentifier: "7396118419123456789",
		Timeline:         1,
		LowKeyGapChecked: true,
		SchemaHistory:    benchSteadyHistory(tables),
	}
	h := NewCDCHandler(context.Background(), rs, map[string]string{"bench_source_0": "id"},
		make(chan []opencdc.Record, 1), false, 1<<16, time.Hour, base, SchemaDriftPolicyHalt)
	commit := pglogrepl.LSN(0x16B3A10)
	var seq uint64
	h.changeKey = func() internal.ChangeKey {
		seq++
		return internal.ChangeKey{CommitLSN: commit, Seq: seq}
	}
	h.txInfo = func() (uint32, time.Time) { return 4242, time.Unix(1_767_225_600, 0) }
	return h
}

// BenchmarkCompactHistoryBuild is what the handler does to make a record's
// position: copy the carried fields into a Position (positionAt), and
// serialize it (buildPosition = positionAt + ToSDKPosition). The first is
// independent of the history's size, since the map is shared, not copied; the
// second is the cost that grew with the table count.
func BenchmarkCompactHistoryBuild(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			h := newCompactBenchHandler(tables)
			var size int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				size = len(h.buildPosition(pglogrepl.LSN(0x16B3A00 + i)))
			}
			b.ReportMetric(float64(size), "pos-bytes")
		})
	}
}

// BenchmarkCompactHistorySerialize is Position.ToSDKPosition alone: the
// json.Marshal of a prepared position, which is what a consumer that re-encodes
// a position pays per record.
func BenchmarkCompactHistorySerialize(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			p := position.Position{
				Type: position.TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 1,
				SchemaHistory: benchSteadyHistory(tables),
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = p.ToSDKPosition()
			}
		})
	}
}

// BenchmarkCompactHistoryAck is CDCIterator.Ack on positions of 1, 10 and 50
// tables: the light parse that skips the history (#483) over its bytes.
func BenchmarkCompactHistoryAck(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			ctx := context.Background()
			h := newCompactBenchHandler(tables)
			iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
			const ring = 256
			positions := make([]opencdc.Position, ring)
			for i := range positions {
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

// BenchmarkCompactHistoryRecordBytes is opencdc.Record.Bytes on a record that
// carries the position, which is what the file destination does per record: the
// JSON of the record includes the position base64-encoded, so its cost follows
// the position's size (ConduitIO/conduit-connector-postgres#482, 12.8% of CPU
// in the 50-table profile).
func BenchmarkCompactHistoryRecordBytes(b *testing.B) {
	for _, tables := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			h := newCompactBenchHandler(tables)
			rec := opencdc.Record{
				Position:  h.buildPosition(pglogrepl.LSN(0x16B3A00)),
				Operation: opencdc.OperationCreate,
				Metadata:  opencdc.Metadata{opencdc.MetadataCollection: "bench_source_0"},
				Key:       opencdc.StructuredData{"id": int64(1)},
				Payload:   opencdc.Change{After: opencdc.StructuredData{"id": int64(1), "payload": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}},
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = rec.Bytes()
			}
		})
	}
}
