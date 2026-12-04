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
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// dbzMessageSource opens a Debezium-mode source on a fresh table and returns
// it with the table name. extra adds settings to the config.
func dbzMessageSource(t *testing.T, extra map[string]string) (context.Context, sdk.Source, string, func(string, ...any)) {
	t.Helper()
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	name := fmt.Sprintf("dbzmsg_%d", time.Now().UnixNano()%1e9)
	_, err := conn.Exec(ctx, "CREATE TABLE "+name+" (id int PRIMARY KEY, v text NOT NULL)")
	is.NoErr(err)
	t.Cleanup(func() {
		bg := context.Background()
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if _, err := conn.Exec(bg, "SELECT pg_drop_replication_slot($1)", name); err == nil {
				break
			}
		}
		_, _ = conn.Exec(bg, "DROP PUBLICATION IF EXISTS "+name)
		_, _ = conn.Exec(bg, "DROP TABLE IF EXISTS "+name)
	})

	cfg := map[string]string{
		"url": test.RepmgrConnString, "tables": name, "cdcMode": "logrepl", "snapshotMode": "never",
		"logrepl.slotName": name, "logrepl.publicationName": name,
		"sdk.schema.extract.key.enabled": "false", "sdk.schema.extract.payload.enabled": "false",
		"debezium.enabled": on, "debezium.topic.prefix": "dbz",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	src := Connector.NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
	octx, cancel := context.WithCancel(ctx)
	is.NoErr(src.Open(octx, nil))
	t.Cleanup(func() {
		cancel()
		_ = src.Teardown(context.Background())
	})
	exec := func(q string, args ...any) {
		_, err := conn.Exec(ctx, q, args...)
		is.NoErr(err)
	}
	return ctx, src, name, exec
}

// readUntil reads until it has n records or the source returns an error.
func readUntil(ctx context.Context, t *testing.T, src sdk.Source, n int) ([]opencdc.Record, error) {
	t.Helper()
	var out []opencdc.Record
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		rctx, c := context.WithTimeout(ctx, time.Second)
		recs, err := src.ReadN(rctx, n-len(out))
		timedOut := rctx.Err() != nil
		c()
		out = append(out, recs...)
		if len(out) >= n {
			return out, nil
		}
		if err != nil && !timedOut {
			return out, err
		}
	}
	return out, nil
}

// TestSource_DebeziumLogicalMessageFailsClosed: Debezium writes every
// pg_logical_emit_message to <prefix>.message and this version cannot, so the
// source must stop with a coded error naming the prefix and the LSN. Before
// the fix the pipeline kept running and the message vanished (invariant 3).
func TestSource_DebeziumLogicalMessageFailsClosed(t *testing.T) {
	is := is.New(t)
	ctx, src, name, exec := dbzMessageSource(t, nil)

	exec("INSERT INTO " + name + " VALUES (1, 'a')")
	exec("SELECT pg_logical_emit_message(true, 'app.audit', 'payload')")
	exec("INSERT INTO " + name + " VALUES (2, 'b')")

	recs, err := readUntil(ctx, t, src, 2)
	is.True(err != nil) // the pipeline stopped instead of running on
	is.True(strings.Contains(err.Error(), "debezium.logical_message_unsupported"))
	is.True(strings.Contains(err.Error(), `"app.audit"`))
	is.True(strings.Contains(err.Error(), "LSN "))
	for _, r := range recs {
		// Nothing after the message was delivered ahead of the refusal.
		is.True(r.Key != nil)
	}
	is.True(len(recs) < 2)
}

// TestSource_DebeziumSkipLogicalMessagesOptIn: with the explicit opt-in the
// messages are skipped (and counted) and the changes around them flow.
func TestSource_DebeziumSkipLogicalMessagesOptIn(t *testing.T) {
	is := is.New(t)
	ctx, src, name, exec := dbzMessageSource(t, map[string]string{"debezium.skipLogicalMessages": on})

	exec("INSERT INTO " + name + " VALUES (1, 'a')")
	exec("SELECT pg_logical_emit_message(true, 'app.audit', 'payload')")
	exec("SELECT pg_logical_emit_message(false, 'app.audit', 'again')")
	exec("INSERT INTO " + name + " VALUES (2, 'b')")

	recs, err := readUntil(ctx, t, src, 2)
	is.NoErr(err)
	is.Equal(len(recs), 2)
	is.Equal(recs[0].Key, opencdc.StructuredData{"id": int32(1)})
	is.Equal(recs[1].Key, opencdc.StructuredData{"id": int32(2)})
}

// TestSource_DebeziumOpenRefusesIdentityIndexWithoutKey: a table whose
// REPLICA IDENTITY USING INDEX lacks the primary key cannot key its deletes;
// Open refuses it before replication starts.
func TestSource_DebeziumOpenRefusesIdentityIndexWithoutKey(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	name := fmt.Sprintf("dbzident_%d", time.Now().UnixNano()%1e9)
	for _, q := range []string{
		"CREATE TABLE " + name + " (id int PRIMARY KEY, v text NOT NULL)",
		"CREATE UNIQUE INDEX " + name + "_v ON " + name + " (v)",
		"ALTER TABLE " + name + " REPLICA IDENTITY USING INDEX " + name + "_v",
	} {
		_, err := conn.Exec(ctx, q)
		is.NoErr(err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = conn.Exec(bg, "SELECT pg_drop_replication_slot($1) FROM pg_replication_slots WHERE slot_name = $1", name)
		_, _ = conn.Exec(bg, "DROP PUBLICATION IF EXISTS "+name)
		_, _ = conn.Exec(bg, "DROP TABLE IF EXISTS "+name)
	})
	cfg := map[string]string{
		"url": test.RepmgrConnString, "tables": name, "cdcMode": "logrepl", "snapshotMode": "never",
		"logrepl.slotName": name, "logrepl.publicationName": name,
		"sdk.schema.extract.key.enabled": "false", "sdk.schema.extract.payload.enabled": "false",
		"debezium.enabled": on, "debezium.topic.prefix": "dbz",
	}
	src := Connector.NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
	err := src.Open(ctx, nil)
	defer func() { _ = src.Teardown(context.Background()) }()
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), "debezium.replica_identity_index_not_key"))
}
