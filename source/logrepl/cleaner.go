// Copyright © 2024 Meroxa, Inc.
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
	"time"

	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// slotInactiveTimeout bounds how long Cleanup waits for a terminated
	// walsender to release its slot.
	slotInactiveTimeout = 10 * time.Second
	// slotInactivePoll is how often Cleanup re-reads pg_replication_slots
	// while waiting.
	slotInactivePoll = 50 * time.Millisecond
)

type CleanupConfig struct {
	URL             string
	SlotName        string
	PublicationName string
}

// Cleanup drops the provided replication slot and publication.
// It will terminate any backends consuming the replication slot before deletion.
func Cleanup(ctx context.Context, c CleanupConfig) error {
	logger := sdk.Logger(ctx)

	pool, err := cpool.New(ctx, c.URL)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer pool.Close()

	var errs []error

	logger.Debug().
		Str("slot", c.SlotName).
		Str("publication", c.PublicationName).
		Msg("removing replication slot and publication")

	if c.SlotName != "" {
		// Terminate any outstanding backends which are consuming the slot before deleting it.
		if _, err := pool.Exec(
			ctx,
			"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=$1 AND active=true", c.SlotName,
		); err != nil {
			errs = append(errs, fmt.Errorf("failed to terminate active backends on slot: %w", err))
		}

		// pg_terminate_backend only signals the walsender and returns before it
		// exits, so the slot is still active for a moment and dropping it right
		// away fails with SQLSTATE 55006 ("replication slot ... is active"),
		// leaving the slot behind and retaining WAL. Wait for it to be released.
		var waitErr error
		// guard: logrepl-cleanup-waits-for-inactive-slot tests=Test_Cleanup_TerminatesActiveSlotHolder
		func() { waitErr = waitSlotReleased(ctx, pool, c.SlotName, slotInactiveTimeout) }()

		// Fail closed: a slot that is still held is not dropped, and the error
		// names it, so the caller knows WAL is still being retained.
		if waitErr != nil {
			errs = append(errs, fmt.Errorf("failed to clean up replication slot %q: %w", c.SlotName, waitErr))
		} else if _, err := pool.Exec(
			ctx,
			"SELECT pg_drop_replication_slot($1)", c.SlotName,
		); err != nil {
			errs = append(errs, fmt.Errorf("failed to clean up replication slot %q: %w", c.SlotName, err))
		}
	} else {
		logger.Warn().Msg("cleanup: skipping replication slot cleanup, name is empty")
	}

	if c.PublicationName != "" {
		if err := internal.DropPublication(
			ctx,
			pool,
			c.PublicationName,
			internal.DropPublicationOptions{IfExists: true},
		); err != nil {
			errs = append(errs, fmt.Errorf("failed to clean up publication %q: %w", c.PublicationName, err))
		}
	} else {
		logger.Warn().Msg("cleanup: skipping publication cleanup, name is empty")
	}

	return errors.Join(errs...)
}

// waitSlotReleased polls until the slot has no active walsender, it does not
// exist, or timeout/ctx expires. On expiry it returns an error naming the slot
// and the pid still holding it; a caller cancellation is reported as such,
// apart from the timeout.
func waitSlotReleased(ctx context.Context, pool *pgxpool.Pool, slot string, timeout time.Duration) error {
	wctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(slotInactivePoll)
	defer ticker.Stop()

	var pid int32
	for {
		err := pool.QueryRow(
			wctx,
			"SELECT coalesce(active_pid, 0) FROM pg_replication_slots WHERE slot_name=$1 AND active",
			slot,
		).Scan(&pid)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // not active, or already gone: the drop reports the latter
		}
		if err != nil && wctx.Err() == nil {
			return fmt.Errorf("failed to read slot activity: %w", err)
		}

		select {
		case <-wctx.Done():
			if ctx.Err() != nil { // the caller gave up before our own deadline
				return fmt.Errorf("canceled while waiting for replication slot %q, still held by backend pid %d: %w", slot, pid, ctx.Err())
			}
			return fmt.Errorf("replication slot %q is still held by backend pid %d after %s: %w", slot, pid, timeout, wctx.Err())
		case <-ticker.C:
		}
	}
}
