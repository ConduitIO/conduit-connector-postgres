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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// The default-output golden: the golden workload run with the Debezium mode
// OFF must produce byte for byte the records it produced before the mode
// existed. The mode is gated (design "Default-output isolation"), and this is
// the test that fails on any change to the default output: operation, key,
// before, after and the metadata that is stable across servers.
//
// testdata/default-output/golden.jsonl was written from the connector at
// v0.24.1 (7a4b303), before any Debezium-mode code, with
// UPDATE_DEFAULT_OUTPUT_GOLDEN=1; it is regenerated only by a deliberate
// change of the default output, which needs its own review.
//
// Tables the default mode cannot read (a composite key, no key) are left out
// of the capture; the workload's statements against them are not published.

const defaultOutputTables = "customers,types,toasty,full_ident,default_ident,numkey,uuidkey,defaults,temporal,sentinel"

// volatileMetadata are metadata keys whose value depends on the run or the
// server, not on the data.
var volatileMetadata = map[string]bool{
	opencdc.MetadataReadAt: true,
}

func TestSource_DefaultOutputGolden(t *testing.T) {
	got := renderDefaultOutput(t, runDefaultWorkload(t))

	const path = "testdata/default-output/golden.jsonl"
	if os.Getenv("UPDATE_DEFAULT_OUTPUT_GOLDEN") == "1" {
		if err := os.MkdirAll("testdata/default-output", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %s (%d records)", path, strings.Count(got, "\n"))
		return
	}
	wantBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	want := string(wantBytes)
	if got == want {
		return
	}
	gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(gl) || i < len(wl); i++ {
		var g, w string
		if i < len(gl) {
			g = gl[i]
		}
		if i < len(wl) {
			w = wl[i]
		}
		if g != w {
			t.Fatalf("the default output changed at record %d (got %d records, golden has %d)\n want: %s\n  got: %s", i, len(gl)-1, len(wl)-1, w, g)
		}
	}
}

func runDefaultWorkload(t *testing.T) []opencdc.Record {
	t.Helper()
	is := is.New(t)
	ctx := test.Context(t)
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)

	name := fmt.Sprintf("dflt_%d", time.Now().UnixNano()%1e9)
	_, err := admin.Exec(ctx, "CREATE DATABASE "+name)
	is.NoErr(err)
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	// The server's own timezone and DateStyle: the default mode reads values
	// through pgx and depends on them (the Debezium mode does not, which is why
	// its golden pins unusual ones). The test database keeps the container's.

	url := strings.Replace(test.RepmgrConnString, "/meroxadb?", "/"+name+"?search_path=golden,public&", 1)
	db := test.ConnectSimple(ctx, t, url)
	schema, stream := goldenStatements(t)
	for _, stmt := range schema {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	src := Connector.NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, map[string]string{
		"url":                                url,
		"tables":                             defaultOutputTables,
		"cdcMode":                            "logrepl",
		"snapshotMode":                       "never",
		"logrepl.withAvroSchema":             "false",
		"logrepl.slotName":                   name,
		"logrepl.publicationName":            name,
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}, src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(src.Config().Validate(ctx))

	openCtx, cancel := context.WithCancel(ctx)
	is.NoErr(src.Open(openCtx, nil))
	t.Cleanup(func() {
		cancel()
		_ = src.Teardown(context.Background())
		bg := context.Background()
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if _, err := admin.Exec(bg, "SELECT pg_drop_replication_slot($1)", name); err == nil {
				break
			}
		}
		_ = db.Close(bg)
	})

	for _, stmt := range stream {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	var recs []opencdc.Record
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for the sentinel record; got %d records", len(recs))
		}
		rctx, c := context.WithTimeout(ctx, time.Second)
		batch, err := src.ReadN(rctx, 100)
		c()
		if err != nil && !strings.Contains(err.Error(), "deadline") && !strings.Contains(err.Error(), "context") {
			t.Fatalf("read: %v", err)
		}
		recs = append(recs, batch...)
		for _, r := range batch {
			is.NoErr(src.Ack(ctx, r.Position))
		}
		if n := len(recs); n > 0 && recs[n-1].Metadata[opencdc.MetadataCollection] == "sentinel" {
			return recs
		}
	}
}

// renderDefaultOutput renders records as stable JSON lines: operation, key,
// before, after and the non-volatile metadata, keys sorted.
func renderDefaultOutput(t *testing.T, recs []opencdc.Record) string {
	t.Helper()
	data := func(d opencdc.Data) any {
		switch d := d.(type) {
		case nil:
			return nil
		case opencdc.StructuredData:
			return jsonSafe(map[string]any(d))
		default:
			return map[string]any{"raw": string(d.Bytes())}
		}
	}
	var b strings.Builder
	for _, r := range recs {
		md := map[string]string{}
		for k, v := range r.Metadata {
			if !volatileMetadata[k] {
				md[k] = v
			}
		}
		line := map[string]any{
			"operation": r.Operation.String(),
			"key":       data(r.Key),
			"before":    data(r.Payload.Before),
			"after":     data(r.Payload.After),
			"metadata":  md,
		}
		out, err := json.Marshal(line) // map keys are sorted
		if err != nil {
			t.Fatalf("marshal record: %v", err)
		}
		b.Write(out)
		b.WriteByte('\n')
	}
	return b.String()
}

// jsonSafe replaces the float values encoding/json cannot write (NaN and the
// infinities) with a string naming them, recursively, so every record renders.
func jsonSafe(v any) any {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Sprintf("float:%v", x)
		}
	case float32:
		if f := float64(x); math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprintf("float:%v", f)
		}
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = jsonSafe(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = jsonSafe(e)
		}
		return out
	}
	return v
}
