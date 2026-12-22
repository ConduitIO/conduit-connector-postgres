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

package test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
)

// ctxCapture keeps the context the SDK hands to a lifecycle call.
type ctxCapture struct {
	sdk.UnimplementedSource
	ctx context.Context
}

func (c *ctxCapture) LifecycleOnCreated(ctx context.Context, _ config.Config) error {
	c.ctx = ctx
	return nil
}

// WithConnectorID returns ctx as the SDK passes it to a connector that Conduit
// runs as connector id: sdk.ConnectorIDFromContext returns id. It goes through
// the SDK's own plugin adapter, so it is the context a real Open or
// LifecycleOnDeleted gets.
func WithConnectorID(ctx context.Context, id string) context.Context {
	c := &ctxCapture{}
	p := sdk.NewSourcePlugin(c, pconnector.PluginConfig{ConnectorID: id}, nil)
	if _, err := p.LifecycleOnCreated(ctx, pconnector.SourceLifecycleOnCreatedRequest{}); err != nil || c.ctx == nil {
		panic(fmt.Sprintf("WithConnectorID: the SDK did not call LifecycleOnCreated: %v", err))
	}
	return c.ctx
}

// ForceDropReplication drops a test's replication slot and publication
// whoever created them: it terminates the walsender that holds the slot,
// waits for it to let go, and drops both. It is test teardown only. The
// connector's own cleanup (logrepl.Cleanup) drops only what the deleted
// connector can prove it created (#557), and tests that start sources
// without a connector ID leave nothing it could prove.
func ForceDropReplication(ctx context.Context, url, slot, publication string) error {
	pool, err := cpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	var errs []error
	if slot != "" {
		if _, err := pool.Exec(ctx,
			"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=$1 AND active", slot); err != nil {
			errs = append(errs, err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			var active bool
			err := pool.QueryRow(ctx, "SELECT coalesce(bool_or(active), false) FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active)
			if err != nil || !active || time.Now().After(deadline) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if _, err := pool.Exec(ctx,
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", slot); err != nil {
			errs = append(errs, fmt.Errorf("drop slot %q: %w", slot, err))
		}
	}
	if publication != "" {
		if _, err := pool.Exec(ctx, fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", publication)); err != nil {
			errs = append(errs, fmt.Errorf("drop publication %q: %w", publication, err))
		}
	}
	return errors.Join(errs...)
}

// CreateDatabase creates an empty database for one test and returns
// connString pointed at it. Its replication slots and the database are
// dropped when the test ends. A test needs one when it depends on which
// logical slots exist in its database: the shared test database holds the
// slots of every package running at the same time.
func CreateDatabase(ctx context.Context, t *testing.T, connString string) string {
	t.Helper()
	name := "db_" + RandomIdentifier(t)
	if len(name) > 63 {
		name = name[:63]
	}
	admin := ConnectSimple(ctx, t, connString)
	if _, err := admin.Exec(ctx, fmt.Sprintf("CREATE DATABASE %q", name)); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = admin.Exec(cctx,
			"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE database = $1 AND active", name)
		time.Sleep(500 * time.Millisecond)
		_, _ = admin.Exec(cctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1", name)
		_, _ = admin.Exec(cctx, fmt.Sprintf("DROP DATABASE IF EXISTS %q WITH (FORCE)", name))
	})
	cfg, err := pgx.ParseConfig(connString)
	if err != nil {
		t.Fatalf("parse %s: %v", connString, err)
	}
	return strings.Replace(connString, "/"+cfg.Database+"?", "/"+name+"?", 1)
}
