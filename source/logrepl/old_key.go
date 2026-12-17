// Copyright © 2022 Meroxa, Inc.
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

	"github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	"github.com/jackc/pgx/v5"
)

// oldKeyTypes are the key column types whose text, as pgoutput sends it under
// the pinned session (DefaultSessionParams), the destination parses back to the
// same value whatever its own session settings: bool, bytea, name, int8, int2,
// int4, text, oid, bpchar, varchar, date, time, timestamp, timestamptz,
// interval, timetz, numeric and uuid.
//
// The dates, times and intervals are carried because the text of an old key is
// only ever the form pgx decodes, which accepts the ISO DateStyle and the
// postgres IntervalStyle alone (verified, design document section 8): a value
// that decoded is canonical, and canonical text parses to the same value under
// any DateStyle, IntervalStyle and TimeZone of the destination (the offset is in
// the text). Floats are not carried: a float4 key written to a float8 column
// leaves a stale row, since the text of the float4 is not the widened value.
// Arrays are not carried. An enum is carried (its text is its label) and a
// domain by its base type, resolved through pg_type (typeKind).
var oldKeyTypes = map[uint32]bool{
	16: true, 17: true, 19: true, 20: true, 21: true, 23: true, 25: true, 26: true,
	1042: true, 1043: true, 1082: true, 1083: true, 1114: true, 1184: true, 1186: true, 1266: true,
	1700: true, 2950: true,
}

// typeKind is what pg_type says about a type that is not a built-in one.
type typeKind struct {
	// Enum is true for an enum type.
	Enum bool
	// Base is the base type of a domain, 0 for a type that is not a domain.
	Base uint32
	// Array is true for an array type.
	Array bool
}

// readTypeKind reads typtype, typbasetype and typcategory of a type.
func readTypeKind(ctx context.Context, q internal.Queryer, oid uint32) (typeKind, error) {
	rows, err := q.Query(ctx, `SELECT typtype::text, typbasetype::oid, typcategory::text FROM pg_type WHERE oid = $1`, oid)
	if err != nil {
		return typeKind{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return typeKind{}, err
		}
		return typeKind{}, fmt.Errorf("type %d: %w", oid, pgx.ErrNoRows)
	}
	var typtype, category string
	var k typeKind
	if err := rows.Scan(&typtype, &k.Base, &category); err != nil {
		return typeKind{}, err
	}
	k.Enum = typtype == "e"
	k.Array = category == "A"
	if typtype != "d" {
		k.Base = 0
	}
	return k, nil
}

// keyTypeCarried reports whether the old value of a key column of type oid
// can be carried as text: a built-in type of oldKeyTypes, an enum, or a domain
// over one of those (resolved through pg_type, followed to its base type). A
// type that cannot be resolved is not carried.
func (h *CDCHandler) keyTypeCarried(ctx context.Context, oid uint32) bool {
	for range 8 { // a domain over a domain over ...
		if oldKeyTypes[oid] {
			return true
		}
		if oid < 16384 || h.loadTypeKind == nil { // a built-in type that is not carried, or no catalog
			return false
		}
		k, ok := h.typeKinds[oid]
		if !ok {
			var err error
			if k, err = h.loadTypeKind(ctx, oid); err != nil {
				return false
			}
			if h.typeKinds == nil {
				h.typeKinds = make(map[uint32]typeKind)
			}
			h.typeKinds[oid] = k
		}
		switch {
		case k.Array:
			return false
		case k.Enum:
			return true
		case k.Base != 0:
			oid = k.Base
		default:
			return false
		}
	}
	return false
}

// keyCheckOf is the value of types.MetadataKeyCheck for the new key: the text of
// each key column as pgoutput sent it, and its source type.
func keyCheckOf(cols []string, text func(int) string, typeName func(int) keyTypeNames) (string, error) {
	values := make(map[string]string, len(cols))
	names := make(map[string]string, len(cols))
	bases := make(map[string]string, len(cols))
	for i, c := range cols {
		n := typeName(i)
		values[c], names[c], bases[c] = text(i), n.Name, n.Base
	}
	return types.NewKeyCheck(values, names, bases).Encode()
}

// keyTypeNames is the source type of a key column and the base type it resolves
// to (the same for anything that is not a domain), as format_type writes them.
type keyTypeNames struct{ Name, Base string }

// keyTypeName is the source type of a key column as format_type writes it, which
// is what the destination compares its own column's type with
// (types.SameKeyType). Without a database (a unit test) it is the OID and
// modifier.
func (h *CDCHandler) keyTypeName(ctx context.Context, oid uint32, typmod int32) (keyTypeNames, error) {
	if h.loadTypeName == nil {
		n := fmt.Sprintf("oid %d typmod %d", oid, typmod)
		return keyTypeNames{n, n}, nil
	}
	k := [2]int64{int64(oid), int64(typmod)}
	if n, ok := h.typeNames[k]; ok {
		return n, nil
	}
	n, err := h.loadTypeName(ctx, oid, typmod)
	if err != nil {
		return keyTypeNames{}, err
	}
	if h.typeNames == nil {
		h.typeNames = make(map[[2]int64]keyTypeNames)
	}
	h.typeNames[k] = n
	return n, nil
}
