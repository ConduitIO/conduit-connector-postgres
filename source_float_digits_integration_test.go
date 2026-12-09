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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
)

// floatCase is one row: the exact float4 and float8 written.
type floatCase struct {
	id     int
	f4, f8 float64
}

// The values round at extra_float_digits=0 (6 significant digits for float4,
// 15 for float8) and must come back bit for bit (invariant 6).
func floatCases() []floatCase {
	// Variables, not constants: Go adds constants exactly, so 0.1+0.2 as a
	// constant is 0.3 and not the float8 0.30000000000000004.
	a, b := 0.1, 0.2
	return []floatCase{
		{id: 1, f4: float64(float32(math.MaxFloat32)), f8: a + b},
		{id: 2, f4: float64(float32(0.1)), f8: math.MaxFloat64},
		{id: 3, f4: float64(float32(1.17549435e-38)), f8: math.SmallestNonzeroFloat64},
		{id: 4, f4: float64(float32(16777215)), f8: 1.0 / 3.0},
		{id: 5, f4: float64(float32(3.1415927)), f8: 123456789.12345678},
	}
}

// TestSource_FloatDigits: a server, database or role whose extra_float_digits
// is 0 (Supabase ships it; ConduitIO/conduit-connector-postgres#519) must not
// change a float. Snapshot and CDC, inserts and updates, with the setting
// pinned to 0 on the database and, in the second case, also written in the URL.
func TestSource_FloatDigits(t *testing.T) {
	for _, tc := range []struct{ name, urlParam string }{
		{"database_setting_0", ""},
		{"url_setting_0", "extra_float_digits=0&"},
		// Text results: the snapshot rows are formatted by the session too.
		{"simple_protocol", "default_query_exec_mode=simple_protocol&"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runFloatDigits(t, tc.urlParam)
		})
	}
}

func runFloatDigits(t *testing.T, urlParam string) {
	ctx := test.Context(t)
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	name := fmt.Sprintf("fd_%d", time.Now().UnixNano()%1e9)
	mustExec := func(c *pgx.Conn, sql string, args ...any) {
		t.Helper()
		if _, err := c.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	mustExec(admin, "CREATE DATABASE "+name)
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	mustExec(admin, "ALTER DATABASE "+name+" SET extra_float_digits = 0")

	url := strings.Replace(test.RepmgrConnString, "/meroxadb?", "/"+name+"?"+urlParam, 1)
	db := test.ConnectSimple(ctx, t, url)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	// The premise: the session the connector would have inherited rounds.
	// A plain pgx connection: ConnectSimple goes through cpool, which pins it.
	raw, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close(context.Background())
	var inherited, shown string
	if err := raw.QueryRow(ctx, "SHOW extra_float_digits").Scan(&inherited); err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRow(ctx, "SELECT (3.4028235e38::float4)::text").Scan(&shown); err != nil {
		t.Fatal(err)
	}
	if inherited != "0" || shown == "3.4028235e+38" {
		t.Fatalf("test premise: session has extra_float_digits=%s and prints %s, want 0 and a rounded text", inherited, shown)
	}

	mustExec(db, "CREATE TABLE floats (id int PRIMARY KEY, f4 float4, f8 float8)")
	cases := floatCases()
	insert := func(id int, f4 float32, f8 float64) {
		mustExec(db, "INSERT INTO floats VALUES ($1, $2, $3)", id, f4, f8)
	}
	for _, c := range cases { // snapshot rows
		insert(c.id, float32(c.f4), c.f8)
	}

	src := Connector.NewSource()
	if err := sdk.Util.ParseConfig(ctx, map[string]string{
		"url": url, "tables": "floats", "cdcMode": "logrepl", "snapshotMode": "initial",
		"logrepl.withAvroSchema": "false", "logrepl.slotName": name, "logrepl.publicationName": name,
		"sdk.schema.extract.key.enabled": "false", "sdk.schema.extract.payload.enabled": "false",
	}, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	openCtx, cancel := context.WithCancel(ctx)
	if err := src.Open(openCtx, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = src.Teardown(context.Background())
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if _, err := admin.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", name); err == nil {
				break
			}
		}
	})

	// CDC: inserts with ids 101.., then an update of the first snapshot row
	// and the first CDC row.
	for _, c := range cases {
		insert(100+c.id, float32(c.f4), c.f8)
	}
	c, d := 0.1, 0.7
	upd4, upd8 := float32(0.7), c+d
	mustExec(db, "UPDATE floats SET f4 = $1, f8 = $2 WHERE id IN (1, 101)", upd4, upd8)

	type want struct {
		op     opencdc.Operation
		f4, f8 float64
	}
	wants := map[string]want{}
	for _, c := range cases {
		wants[fmt.Sprintf("snapshot/%d", c.id)] = want{opencdc.OperationSnapshot, c.f4, c.f8}
		wants[fmt.Sprintf("create/%d", 100+c.id)] = want{opencdc.OperationCreate, c.f4, c.f8}
	}
	wants["update/1"] = want{opencdc.OperationUpdate, float64(upd4), upd8}
	wants["update/101"] = want{opencdc.OperationUpdate, float64(upd4), upd8}

	got := readFloatRecords(ctx, t, src, len(wants))
	for k, w := range wants {
		r, ok := got[k]
		if !ok {
			t.Errorf("%s: no record", k)
			continue
		}
		after, _ := r.Payload.After.(opencdc.StructuredData)
		if f4, f8 := toFloat(after["f4"]), toFloat(after["f8"]); f4 != w.f4 || f8 != w.f8 {
			t.Errorf("%s: got f4=%v f8=%v, want f4=%v f8=%v (the float was changed)", k, f4, f8, w.f4, w.f8)
		}
	}
}

// readFloatRecords reads and acks until n distinct records arrived, keyed by
// "<operation>/<id>".
func readFloatRecords(ctx context.Context, t *testing.T, src sdk.Source, n int) map[string]opencdc.Record {
	t.Helper()
	got := map[string]opencdc.Record{}
	for deadline := time.Now().Add(time.Minute); len(got) < n && time.Now().Before(deadline); {
		rctx, c := context.WithTimeout(ctx, time.Second)
		batch, err := src.ReadN(rctx, 100)
		c()
		if err != nil && !strings.Contains(err.Error(), "deadline") && !strings.Contains(err.Error(), "context") {
			t.Fatalf("read: %v", err)
		}
		for _, r := range batch {
			if err := src.Ack(ctx, r.Position); err != nil {
				t.Fatal(err)
			}
			k, _ := r.Key.(opencdc.StructuredData)
			got[fmt.Sprintf("%s/%v", strings.ToLower(r.Operation.String()), k["id"])] = r
		}
	}
	return got
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	}
	return math.NaN()
}

// TestPool_PinsFloatDigits: every connection cpool hands out, replication or
// not, runs with extra_float_digits=3 whatever the database or the URL say.
// This is the premise of the CDC fix: pgoutput writes values with the
// walsender session's setting, so the replication connection's startup
// parameters decide the text the connector parses.
func TestPool_PinsFloatDigits(t *testing.T) {
	ctx := test.Context(t)
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	name := fmt.Sprintf("fdp_%d", time.Now().UnixNano()%1e9)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") })
	if _, err := admin.Exec(ctx, "ALTER DATABASE "+name+" SET extra_float_digits = 0"); err != nil {
		t.Fatal(err)
	}
	url := strings.Replace(test.RepmgrConnString, "/meroxadb?", "/"+name+"?extra_float_digits=-5&", 1)
	pool, err := cpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	show := func(ctx context.Context) string {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		defer conn.Release()
		res, err := conn.Conn().PgConn().Exec(ctx, "SHOW extra_float_digits").ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		return string(res[0].Rows[0][0])
	}
	if got := show(ctx); got != "3" {
		t.Errorf("regular connection: extra_float_digits = %s, want 3", got)
	}
	if got := show(cpool.WithReplication(ctx)); got != "3" {
		t.Errorf("replication connection: extra_float_digits = %s, want 3", got)
	}
}
