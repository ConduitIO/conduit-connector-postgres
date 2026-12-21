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

	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// readThroughPayloadSchema runs the records the handler emitted through the
// SDK's payload schema extraction and encoding, the way an opted-in source
// does (sdk.schema.extract.payload.enabled: true), and decodes Before and
// After again with the schema the record carries (Avro decodes an int column
// as int).
func readThroughPayloadSchema(
	ctx context.Context, t *testing.T, ch chan []opencdc.Record,
) (before, after opencdc.StructuredData, err error) {
	t.Helper()
	is := is.New(t)
	recs := <-ch
	is.Equal(len(recs), 1)

	extraction := (&sdk.SourceWithSchemaExtraction{
		SchemaTypeStr:  schema.TypeAvro.String(),
		PayloadEnabled: lang.Ptr(true),
		PayloadSubject: lang.Ptr("payload"),
		KeyEnabled:     lang.Ptr(false),
		KeySubject:     lang.Ptr("key"),
	}).Wrap(&staticSource{recs: recs})
	got, err := sdk.SourceWithEncoding{}.Wrap(extraction).ReadN(ctx, 1)
	if err != nil {
		return nil, nil, err
	}
	is.Equal(len(got), 1)

	subject, err := got[0].Metadata.GetPayloadSchemaSubject()
	is.NoErr(err)
	version, err := got[0].Metadata.GetPayloadSchemaVersion()
	is.NoErr(err)
	sch, err := schema.Get(ctx, subject, version)
	is.NoErr(err)
	is.NoErr(sch.Unmarshal(got[0].Payload.Before.Bytes(), &before))
	is.NoErr(sch.Unmarshal(got[0].Payload.After.Bytes(), &after))
	return before, after, nil
}

// Invariant 6: schema handling never silently mangles data. With
// logrepl.withAvroSchema false the connector attaches no payload schema, so
// an opted-in SDK payload schema is inferred from After and, before SDK
// v0.18.3, Before was encoded with it. Under REPLICA IDENTITY FULL the old
// row is complete, so a column that is NULL in one image and set in the other
// made the images differ in shape: NULL in Before and a value in After failed
// every read, and the source stopped again on every restart.
func TestHandler_Update_ImagesOfDifferentShape_PayloadSchema(t *testing.T) {
	tests := []struct {
		name       string
		old, new   *pglogrepl.TupleData
		wantBefore opencdc.StructuredData
		wantAfter  opencdc.StructuredData
	}{{
		name:       "NULL before, value after",
		old:        tuple(txt("1"), txt("10"), null()),
		new:        tuple(txt("1"), txt("10"), txt("x")),
		wantBefore: opencdc.StructuredData{"id": int64(1), "i": 10, "t": nil},
		wantAfter:  opencdc.StructuredData{"id": int64(1), "i": 10, "t": "x"},
	}, {
		name:       "value before, NULL after",
		old:        tuple(txt("1"), txt("10"), txt("x")),
		new:        tuple(txt("1"), txt("10"), null()),
		wantBefore: opencdc.StructuredData{"id": int64(1), "i": 10, "t": "x"},
		wantAfter:  opencdc.StructuredData{"id": int64(1), "i": 10, "t": nil},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			is := is.New(t)
			h, ch, _ := newBeforeTestHandler(ctx, t, false) // withAvroSchema: false

			is.NoErr(h.handleUpdate(ctx, &pglogrepl.UpdateMessage{
				RelationID:   1,
				OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
				OldTuple:     tc.old,
				NewTuple:     tc.new,
			}, 1))

			before, after, err := readThroughPayloadSchema(ctx, t, ch)
			is.NoErr(err) // the read must not fail on a differing shape
			is.Equal(before, tc.wantBefore)
			is.Equal(after, tc.wantAfter)
		})
	}
}
