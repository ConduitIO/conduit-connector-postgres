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

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

type fakeIdentityRow struct {
	identity  string
	pk, ident []string
}

func (f fakeIdentityRow) Scan(dest ...any) error {
	*dest[0].(*string), *dest[1].(*string), *dest[2].(*string) = f.identity, "public", "t"
	*dest[3].(*[]string), *dest[4].(*[]string) = f.pk, f.ident
	return nil
}

type fakeQuerier struct{ row fakeIdentityRow }

func (f fakeQuerier) QueryRow(context.Context, string, ...any) pgx.Row { return f.row }

// TestCheckTable_IndexWithoutTheKey: the start-time identity check refuses an
// identity index that lacks a primary key column, and accepts one that has it.
func TestCheckTable_IndexWithoutTheKey(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	err := CheckTable(ctx, fakeQuerier{fakeIdentityRow{"i", []string{"id"}, []string{"name"}}}, "t")
	is.Equal(CodeOf(err), CodeReplicaIdentityIndexNotKey)
	is.NoErr(CheckTable(ctx, fakeQuerier{fakeIdentityRow{"i", []string{"id"}, []string{"id", "name"}}}, "t"))
	is.NoErr(CheckTable(ctx, fakeQuerier{fakeIdentityRow{"d", []string{"id"}, nil}}, "t"))
}

func TestNewTable_CatalogSkewIsRefused(t *testing.T) {
	is := is.New(t)
	s := testSettings()
	rel := &pglogrepl.RelationMessage{
		RelationID: 1, Namespace: "public", RelationName: "t", ReplicaIdentity: 'd',
		Columns: []*pglogrepl.RelationMessageColumn{{Flags: 1, Name: "id", DataType: 23, TypeModifier: -1}},
	}
	// The catalog says text, the stream says int4: a DDL raced the read.
	_, err := newTable(rel, catalogTable{columns: []catalogColumn{{name: "id", typeOID: 25}}, keyColumns: []string{"id"}}, testTypes(), &s)
	is.Equal(CodeOf(err), CodeCatalogSkew)
	// The key column is not in the stream's shape.
	_, err = newTable(rel, catalogTable{columns: []catalogColumn{{name: "id", typeOID: 23}}, keyColumns: []string{"gone"}}, testTypes(), &s)
	is.Equal(CodeOf(err), CodeCatalogSkew)
}

func TestBuilder_OldKeyTupleShapeMismatchIsCatalogSkew(t *testing.T) {
	is := is.New(t)
	b, _ := fixture(t, 'd')
	begin(b, 700)
	_, err := b.Delete(context.Background(), &pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple: tuple(text("5"))}, 0x100)
	is.Equal(CodeOf(err), CodeCatalogSkew)
}
