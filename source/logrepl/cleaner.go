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
