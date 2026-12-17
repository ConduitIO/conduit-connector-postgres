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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	pginternal "github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

func TestReconcileKeys(t *testing.T) {
	single := map[string]string{"s": "id"}
	comp := map[string][]string{"c": {"b", "a"}}
	tables := []string{"s", "c"}
	oids := map[string]uint32{"s": 400, "c": 500}
	stamped := map[string][]string{"s": {"id"}, "c": {"b", "a"}}
	snap := position.TypeSnapshot

	for _, tc := range []struct {
		name    string
		pos     position.Position
		wantErr bool
		want    map[string][]string
	}{
		{name: "empty position adopts", pos: position.Position{}, want: stamped},
		{name: "same stamps resume", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: stamped}, want: stamped},
		{name: "composite key reordered", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id"}, "c": {"a", "b"}}}, wantErr: true},
		{name: "composite column added", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id"}, "c": {"b"}}}, wantErr: true},
		{name: "composite column dropped", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id"}, "c": {"b", "a", "z"}}}, wantErr: true},
		{name: "single column changed", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"other"}, "c": {"b", "a"}}}, wantErr: true},
		{name: "single to composite", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id"}, "c": {"b"}}}, wantErr: true},
		{name: "composite to single", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id", "x"}, "c": {"b", "a"}}}, wantErr: true},
		{name: "same columns, other constraint OID", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: stamped, PKConstraints: map[string]uint32{"c": 499}}, wantErr: true},
		{name: "single column, other constraint OID", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: stamped, PKConstraints: map[string]uint32{"s": 399, "c": 500}}, wantErr: true},
		{name: "same constraint OID resumes", pos: position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: stamped, PKConstraints: map[string]uint32{"s": 400, "c": 500}}, want: stamped},
		{
			name: "composite table is new to a stamped position",
			pos:  position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"s": {"id"}}},
			want: stamped,
		},
		{
			name:    "composite table on a v6 position",
			pos:     position.Position{Version: 6, Type: position.TypeCDC, LastLSN: "0/1"},
			wantErr: true,
		},
		{
			name:    "composite table on a v6 snapshot position",
			pos:     position.Position{Version: 6, Type: snap, Snapshots: position.SnapshotPositions{"s": {LastRead: 1, SnapshotEnd: 2, FromMin: true}}},
			wantErr: true,
		},
		{
			name:    "legacy entry for a now composite table",
			pos:     position.Position{Type: snap, KeyColumns: map[string][]string{"s": {"id"}}, Snapshots: position.SnapshotPositions{"c": {LastRead: 1, SnapshotEnd: 2, FromMin: true}}},
			wantErr: true,
		},
		{
			name: "composite entry resumes",
			pos: position.Position{Type: snap, KeyColumns: stamped,
				CompositeSnapshots: position.CompositeSnapshotPositions{"c": {LastRead: []int64{1, 2}, SnapshotEnd: []int64{3, 4}}}},
			want: stamped,
		},
		{
			name: "composite entry of the wrong arity",
			pos: position.Position{Type: snap, KeyColumns: stamped,
				CompositeSnapshots: position.CompositeSnapshotPositions{"c": {LastRead: []int64{1}, SnapshotEnd: []int64{3, 4}}}},
			wantErr: true,
		},
		{
			name: "composite snapshot entry of a table that is now single",
			pos: position.Position{Type: snap, KeyColumns: stamped,
				CompositeSnapshots: position.CompositeSnapshotPositions{"s": {LastRead: []int64{1, 2}, SnapshotEnd: []int64{3, 4}}}},
			wantErr: true,
		},
		{
			name: "entries of tables no longer captured are dropped",
			pos:  position.Position{Type: position.TypeCDC, LastLSN: "0/1", KeyColumns: map[string][]string{"gone": {"x", "y"}, "s": {"id"}, "c": {"b", "a"}}},
			want: stamped,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			pos := tc.pos
			err := ReconcileKeys(&pos, tables, single, comp, oids)
			if tc.wantErr {
				is.True(err != nil)
				is.True(strings.HasPrefix(err.Error(), ErrorCodePrimaryKeyChanged+": "))
				return
			}
			is.NoErr(err)
			is.Equal(pos.KeyColumns, tc.want)
			is.Equal(pos.PKConstraints, oids) // adopted and stamped
		})
	}

	t.Run("single-column tables of a v6 position are adopted", func(t *testing.T) {
		is := is.New(t)
		pos := position.Position{Version: 6, Type: position.TypeCDC, LastLSN: "0/1"}
		is.NoErr(ReconcileKeys(&pos, []string{"s"}, single, nil, map[string]uint32{"s": 400}))
		is.Equal(pos.KeyColumns, map[string][]string{"s": {"id"}})
		is.Equal(pos.PKConstraints, map[string]uint32{"s": 400}) // adopted, not refused
	})
}

func TestCDCHandler_CompositeKey(t *testing.T) {
	h := &CDCHandler{
		tableKeys:     map[string]string{"s": "id"},
		compositeKeys: map[string][]string{"c": {"b", "a"}},
	}

	t.Run("record key holds every key column", func(t *testing.T) {
		is := is.New(t)
		got := h.buildRecordKey(map[string]any{"a": int32(1), "b": int64(2), "v": "x"}, "c")
		is.Equal(got, opencdc.StructuredData{"a": int32(1), "b": int64(2)})
	})

	t.Run("single-column key is unchanged", func(t *testing.T) {
		is := is.New(t)
		got := h.buildRecordKey(map[string]any{"id": int32(7), "v": "x"}, "s")
		is.Equal(got, opencdc.StructuredData{"id": int32(7)})
	})

	t.Run("avro key columns", func(t *testing.T) {
		is := is.New(t)
		is.Equal(h.avroKeyColumns("c"), []string{"b", "a"})
		is.Equal(h.avroKeyColumns("s"), []string{"id"})
		is.Equal(h.avroKeyColumns("none"), []string{""})
	})
}

func TestHandler_CompositeDeleteMissingKeyColumnHalts(t *testing.T) {
	h := &CDCHandler{compositeKeys: map[string][]string{"c": {"b", "a"}}}
	for _, tc := range []struct {
		name    string
		key     opencdc.StructuredData
		wantErr bool
	}{
		{name: "both present", key: opencdc.StructuredData{"a": int32(1), "b": int32(2)}},
		{name: "one missing", key: opencdc.StructuredData{"b": int32(2)}, wantErr: true},
		{name: "one nil", key: opencdc.StructuredData{"a": nil, "b": int32(2)}, wantErr: true},
		{name: "none", key: opencdc.StructuredData{}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			err := h.requireDeleteKey(tc.key, "c", pglogrepl.LSN(10))
			if !tc.wantErr {
				is.NoErr(err)
				return
			}
			is.True(err != nil)
			is.True(strings.HasPrefix(err.Error(), ErrorCodeReplicaIdentityExcludesKey+": "))
		})
	}
}

func ckRel(identity uint8, cols ...*pglogrepl.RelationMessageColumn) *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{RelationID: 1, Namespace: "public", RelationName: "c", ReplicaIdentity: identity, Columns: cols}
}

func ckCol(name string, flags uint8) *pglogrepl.RelationMessageColumn {
	return &pglogrepl.RelationMessageColumn{Name: name, Flags: flags}
}

func TestCDCHandler_CompositeKeyChangedMidRunHalts(t *testing.T) {
	h := &CDCHandler{compositeKeys: map[string][]string{"c": {"a", "b"}}}
	for _, tc := range []struct {
		name    string
		rel     *pglogrepl.RelationMessage
		wantErr bool
	}{
		{name: "default, same key", rel: ckRel('d', ckCol("a", 1), ckCol("b", 1), ckCol("c", 0))},
		{name: "default, column added to the key", rel: ckRel('d', ckCol("a", 1), ckCol("b", 1), ckCol("c", 1)), wantErr: true},
		{name: "default, column dropped from the key", rel: ckRel('d', ckCol("a", 1), ckCol("b", 0), ckCol("c", 0)), wantErr: true},
		{name: "default, other columns", rel: ckRel('d', ckCol("a", 0), ckCol("b", 0), ckCol("c", 1)), wantErr: true},
		{name: "index covering the key", rel: ckRel('i', ckCol("a", 1), ckCol("b", 1), ckCol("c", 1))},
		{name: "index missing a key column", rel: ckRel('i', ckCol("a", 1), ckCol("b", 0), ckCol("c", 1)), wantErr: true},
		{name: "full cannot be told by the flags", rel: ckRel('f', ckCol("a", 1), ckCol("b", 1), ckCol("c", 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			err := h.checkRelationKey(context.Background(), tc.rel)
			if !tc.wantErr {
				is.NoErr(err)
				return
			}
			is.True(err != nil)
			is.True(strings.HasPrefix(err.Error(), ErrorCodePrimaryKeyChanged+": "))
		})
	}

	t.Run("a single-column table is not checked", func(t *testing.T) {
		is := is.New(t)
		is.NoErr((&CDCHandler{tableKeys: map[string]string{"s": "id"}}).checkRelationKey(context.Background(),
			&pglogrepl.RelationMessage{Namespace: "public", RelationName: "s", ReplicaIdentity: 'd',
				Columns: []*pglogrepl.RelationMessageColumn{ckCol("id", 0)}}))
	})
}

// A PK change under a covering index leaves the flags as they were; the
// catalog read is what catches it.
func TestCDCHandler_CompositeKeyCatalogReread(t *testing.T) {
	rel := ckRel('i', ckCol("a", 1), ckCol("b", 1), ckCol("c", 1)) // flags identical before and after the change
	load := func(cols []string, oid uint32, err error) func(context.Context, uint32) (pginternal.PrimaryKey, error) {
		return func(context.Context, uint32) (pginternal.PrimaryKey, error) {
			return pginternal.PrimaryKey{Columns: cols, ConstraintOID: oid}, err
		}
	}
	for _, tc := range []struct {
		name    string
		load    func(context.Context, uint32) (pginternal.PrimaryKey, error)
		wantErr bool
	}{
		{name: "catalog agrees", load: load([]string{"a", "c"}, 500, nil)},
		{name: "catalog has another key", load: load([]string{"a", "b"}, 500, nil), wantErr: true},
		{name: "catalog has a longer key", load: load([]string{"a", "c", "b"}, 500, nil), wantErr: true},
		{name: "same columns, key dropped and added again", load: load([]string{"a", "c"}, 501, nil), wantErr: true},
		{name: "catalog cannot be read", load: load(nil, 0, errors.New("boom")), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			h := &CDCHandler{
				compositeKeys:  map[string][]string{"c": {"a", "c"}},
				pkConstraints:  map[string]uint32{"c": 500},
				loadPrimaryKey: tc.load,
			}
			err := h.checkRelationKey(context.Background(), rel)
			if !tc.wantErr {
				is.NoErr(err)
				return
			}
			is.True(err != nil)
			is.True(strings.HasPrefix(err.Error(), ErrorCodePrimaryKeyChanged+": "))
		})
	}
}

func TestCDCHandler_KeyChangeOldKey(t *testing.T) {
	col := func(name string, oid uint32) *pglogrepl.RelationMessageColumn {
		return &pglogrepl.RelationMessageColumn{Name: name, DataType: oid}
	}
	relOf := func(oidA, oidB uint32) *pglogrepl.RelationMessage {
		return &pglogrepl.RelationMessage{RelationID: 1, RelationName: "c", Columns: []*pglogrepl.RelationMessageColumn{col("a", oidA), col("b", oidB), col("v", 25)}}
	}
	rel := relOf(23, 25)
	tup := func(vals ...string) *pglogrepl.TupleData {
		td := &pglogrepl.TupleData{}
		for _, v := range vals {
			switch v {
			case "u":
				td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'u'})
			case "n":
				td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'n'})
			default:
				td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 't', Data: []byte(v)})
			}
		}
		return td
	}
	newHandler := func() *CDCHandler {
		return &CDCHandler{
			compositeKeys: map[string][]string{"c": {"a", "b"}},
			loadTypeName: func(_ context.Context, oid uint32, _ int32) (keyTypeNames, error) {
				names := map[uint32]string{23: "integer", 25: "text", 700: "real", 869: "inet", 1184: "timestamp with time zone", 3802: "jsonb"}
				if n, ok := names[oid]; ok {
					return keyTypeNames{Name: n, Base: n}, nil
				}
				n := fmt.Sprintf("type%d", oid)
				return keyTypeNames{Name: n, Base: n}, nil
			},
			loadTypeKind: func(_ context.Context, oid uint32) (typeKind, error) {
				switch oid {
				case 20001: // an enum
					return typeKind{Enum: true}, nil
				case 20002: // a domain over int4
					return typeKind{Base: 23}, nil
				case 20003: // a domain over a domain over a float8
					return typeKind{Base: 20004}, nil
				case 20004:
					return typeKind{Base: 701}, nil
				case 20005: // an array
					return typeKind{Array: true}, nil
				}
				return typeKind{}, errors.New("unknown type")
			},
		}
	}
	full := map[string]any{"a": int32(5), "b": "q", "v": "x"}

	for _, tc := range []struct {
		name        string
		old, new    *pglogrepl.TupleData
		newValues   map[string]any
		want        map[string]string
		wantStopped bool
		wantReason  string // a substring of the stop's reason
		rel         *pglogrepl.RelationMessage
		deferrable  bool
	}{
		{name: "no old tuple: key unchanged", old: nil, new: tup("1", "q", "x"), newValues: full},
		{name: "FULL: old tuple sent for a non-key update", old: tup("1", "q", "w"), new: tup("1", "q", "x"), newValues: full},
		{name: "USING INDEX: K tuple for another column", old: tup("1", "q", "n"), new: tup("1", "q", "x"), newValues: full},
		{name: "first key column changed", old: tup("1", "q", "n"), new: tup("5", "q", "x"), newValues: full, want: map[string]string{"a": "1", "b": "q"}},
		{name: "second key column changed", old: tup("1", "q", "n"), new: tup("1", "r", "x"), newValues: full, want: map[string]string{"a": "1", "b": "q"}},
		{name: "key column unchanged TOAST", old: tup("1", "q", "n"), new: tup("u", "q", "x"), newValues: full},
		{name: "old tuple has no value for a key column", old: tup("1", "n", "n"), new: tup("5", "q", "x"), newValues: full, wantStopped: true},
		{name: "invalid UTF-8", old: tup("1", "\xff", "n"), new: tup("5", "q", "x"), newValues: full, wantStopped: true},
		{name: "a deferrable primary key", old: tup("1", "q", "n"), new: tup("5", "q", "x"), newValues: full, wantStopped: true, deferrable: true},
		{name: "unchanged TOASTed value the new row lacks", old: tup("1", "q", "n"), new: tup("5", "q", "u"),
			newValues: map[string]any{"a": int32(5), "b": "q"}, wantStopped: true},
		// The types.
		{name: "timestamptz is carried", old: tup("2026-05-06 15:30:00.123456+05:30", "q", "n"), new: tup("2026-05-07 15:30:00+05:30", "q", "x"), newValues: full, rel: relOf(1184, 25),
			want: map[string]string{"a": "2026-05-06 15:30:00.123456+05:30", "b": "q"}},
		{name: "date, time, timestamp, interval, timetz are carried", old: tup("2026-05-06", "10:11:12.5", "n"), new: tup("2026-05-07", "10:11:12.5", "x"), newValues: full, rel: relOf(1082, 1083),
			want: map[string]string{"a": "2026-05-06", "b": "10:11:12.5"}},
		{name: "interval and timestamp", old: tup("-1 days -02:00:00", "2026-05-06 10:00:00", "n"), new: tup("1 day", "2026-05-06 10:00:00", "x"), newValues: full, rel: relOf(1186, 1114),
			want: map[string]string{"a": "-1 days -02:00:00", "b": "2026-05-06 10:00:00"}},
		{name: "an enum is carried", old: tup("red", "q", "n"), new: tup("blue", "q", "x"), newValues: full, rel: relOf(20001, 25), want: map[string]string{"a": "red", "b": "q"}},
		{name: "a domain over int4 is carried", old: tup("1", "q", "n"), new: tup("2", "q", "x"), newValues: full, rel: relOf(20002, 25), want: map[string]string{"a": "1", "b": "q"}},
		{name: "a domain over a domain over float8 is not", old: tup("1", "q", "n"), new: tup("2", "q", "x"), newValues: full, rel: relOf(20003, 25), wantStopped: true},
		{name: "an array is not", old: tup("{1}", "q", "n"), new: tup("{2}", "q", "x"), newValues: full, rel: relOf(20005, 25), wantStopped: true},
		{name: "inet is not", old: tup("10.0.0.1", "q", "n"), new: tup("10.0.0.2", "q", "x"), newValues: full, rel: relOf(869, 25), wantStopped: true, wantReason: "has the type inet"},
		{name: "jsonb is not", old: tup(`{"a": 1}`, "q", "n"), new: tup(`{"a": 2}`, "q", "x"), newValues: full, rel: relOf(3802, 25), wantStopped: true, wantReason: "has the type jsonb"},
		{name: "a float is not (float4 to float8 leaves a stale row)", old: tup("0.100000001", "q", "n"), new: tup("0.2", "q", "x"), newValues: full, rel: relOf(700, 25), wantStopped: true},
		{name: "a type that cannot be resolved is not", old: tup("1", "q", "n"), new: tup("2", "q", "x"), newValues: full, rel: relOf(29999, 25), wantStopped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			r := rel
			if tc.rel != nil {
				r = tc.rel
			}
			h := newHandler()
			if tc.deferrable {
				h.deferrablePK = map[string]bool{"c": true}
			}
			got, check, err := h.oldKeyOf(context.Background(), r, &pglogrepl.UpdateMessage{OldTuple: tc.old, NewTuple: tc.new}, tc.newValues, 10)
			if tc.wantStopped {
				is.True(err != nil)
				is.True(strings.HasPrefix(err.Error(), ErrorCodeKeyChangeUnsupported+": "))
				if tc.wantReason != "" {
					is.True(strings.Contains(err.Error(), tc.wantReason)) // the reason names the type
					// and the rule, not only floats and arrays
					is.True(strings.Contains(err.Error(), "not one of the types whose old value can be carried"))
					is.True(!strings.Contains(err.Error(), "(a float or an array)"))
				}
				return
			}
			is.NoErr(err)
			is.Equal(got, tc.want)
			is.Equal(check != "", tc.want != nil) // the check rides with the old key
		})
	}

	// When the catalog cannot name the type, the reason names its OID and the
	// update still stops (the type is not carried either way).
	for name, hook := range map[string]func(context.Context, uint32, int32) (keyTypeNames, error){
		"the type name lookup fails": func(context.Context, uint32, int32) (keyTypeNames, error) {
			return keyTypeNames{}, errors.New("catalog unavailable")
		},
		"the type name is empty": func(context.Context, uint32, int32) (keyTypeNames, error) {
			return keyTypeNames{}, nil
		},
	} {
		t.Run("an unnamed type is reported by OID: "+name, func(t *testing.T) {
			is := is.New(t)
			h := newHandler()
			h.loadTypeName = hook
			r := &pglogrepl.RelationMessage{RelationName: "c", Columns: []*pglogrepl.RelationMessageColumn{
				{Name: "a", Flags: 1, DataType: 700}, {Name: "b", Flags: 1, DataType: 25},
			}}
			_, _, err := h.oldKeyOf(context.Background(), r, &pglogrepl.UpdateMessage{OldTuple: tup("0.5", "q", "n"), NewTuple: tup("0.6", "q", "x")}, full, 10)
			is.True(err != nil)
			is.True(strings.HasPrefix(err.Error(), ErrorCodeKeyChangeUnsupported+": "))
			is.True(strings.Contains(err.Error(), "has the type with OID 700,"))
		})
	}

	t.Run("a single-column table is carried too", func(t *testing.T) {
		is := is.New(t)
		h := &CDCHandler{tableKeys: map[string]string{"c": "a"}}
		got, check, err := h.oldKeyOf(context.Background(), rel, &pglogrepl.UpdateMessage{OldTuple: tup("1", "q", "n"), NewTuple: tup("5", "q", "x")}, full, 10)
		is.NoErr(err)
		is.Equal(got, map[string]string{"a": "1"})
		kc, err := types.ParseKeyCheck(check)
		is.NoErr(err)
		is.Equal(kc.New, map[string]string{"a": "5"}) // the new key's text, as the new tuple has it
	})
}
