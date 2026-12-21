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

package debezium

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

// staticSource returns fixed records, so a test can run them through SDK
// middleware.
type staticSource struct {
	sdk.UnimplementedSource
	recs []opencdc.Record
}

func (s *staticSource) ReadN(context.Context, int) ([]opencdc.Record, error) {
	return s.recs, nil
}

// Invariant 6: schema handling never silently mangles data. Debezium mode
// attaches no payload schema and refuses sdk.schema.extract.payload.enabled:
// true at configuration time (guard dbz-schema-extract-refused), so this path
// is not reachable today. The test is a backstop in case that refusal is ever
// removed: an SDK-inferred schema built from After alone (before SDK v0.18.3)
// could not encode the Before of a primary-key change under the default
// replica identity, whose key-only old tuple leaves NULL (or the D15 fill) in
// every other column while After has values.
func TestBuilder_PrimaryKeyChange_PayloadSchema(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	b, _ := fixture(t, 'd')
	begin(b, 700)

	rec, err := b.Update(ctx, &pglogrepl.UpdateMessage{
		RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple: tuple(text("1"), null, null, null, null, null, null),
		NewTuple: tuple(text("2"), text("a"), text("3"), text("a note"), text(`\x0102`), text("{x,y}"), text("2024-03-15 08:11:12+00")),
	}, 0x100)
	is.NoErr(err)
	is.True(rec.Payload.Before != nil)

	extraction := (&sdk.SourceWithSchemaExtraction{
		SchemaTypeStr:  schema.TypeAvro.String(),
		PayloadEnabled: lang.Ptr(true),
		PayloadSubject: lang.Ptr("payload"),
		KeyEnabled:     lang.Ptr(false),
		KeySubject:     lang.Ptr("key"),
	}).Wrap(&staticSource{recs: []opencdc.Record{rec}})
	got, err := sdk.SourceWithEncoding{}.Wrap(extraction).ReadN(ctx, 1)
	is.NoErr(err) // the read must not fail on a differing shape
	is.Equal(len(got), 1)

	subject, err := got[0].Metadata.GetPayloadSchemaSubject()
	is.NoErr(err)
	version, err := got[0].Metadata.GetPayloadSchemaVersion()
	is.NoErr(err)
	sch, err := schema.Get(ctx, subject, version)
	is.NoErr(err)

	var before, after opencdc.StructuredData
	is.NoErr(sch.Unmarshal(got[0].Payload.Before.Bytes(), &before))
	is.NoErr(sch.Unmarshal(got[0].Payload.After.Bytes(), &after))

	// Before: the old key, and what the connector fills for the columns the
	// key-only tuple lacks (D15). After: the new row. Neither image loses a
	// field or a value to the other's shape.
	is.Equal(len(before), len(rec.Payload.Before.(opencdc.StructuredData)))
	is.Equal(len(after), len(rec.Payload.After.(opencdc.StructuredData)))
	is.Equal(before["id"], 1)
	is.Equal(before["note"], nil)
	is.Equal(before["qty"], 7)
	is.Equal(after["id"], 2)
	is.Equal(after["note"], "a note")
	is.Equal(after["qty"], 3)
	is.Equal(after["name"], "a")
}
