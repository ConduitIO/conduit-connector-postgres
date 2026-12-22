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

//go:build externalstate

package externalstate

import (
	"context"
	"testing"
	"time"
)

// Case: slot dropped before the first acknowledgement. The source streams,
// reads rows without acking any, and stops; someone drops the slot and more
// rows are written. Conduit saves a position only on an ack, so the restart
// has none, and it is not announced as a first start. It must deliver every
// row (impossible: the slot that held them is gone) or be refused with
// start_position_lost; creating a new slot would skip them silently.
func TestExternalState_SlotDroppedBeforeFirstAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	conn := admin(ctx, t)
	sc := newScenario(ctx, t, conn)
	url := pgURL(superUser, superPass)

	src, err := sc.open(ctx, url, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc.insert(ctx, t, conn, 1, 2)
	// Read without acking: nothing is saved.
	var read int
	for deadline := time.Now().Add(30 * time.Second); read == 0 && time.Now().Before(deadline); {
		rctx, rcancel := context.WithTimeout(ctx, 2*time.Second)
		recs, err := src.ReadN(rctx, 10)
		rcancel()
		if err != nil && !isNothingYet(err) {
			t.Fatalf("setup: read: %v", err)
		}
		read += len(recs)
	}
	if read == 0 {
		t.Fatal("setup: no row was read")
	}
	teardown(t, src)

	dropSlot(conn, sc.table)
	sc.insert(ctx, t, conn, 3)

	src2, openErr := sc.open(ctx, url, nil, nil) // a restart: no position, not announced
	var got map[int]bool
	if openErr == nil {
		defer teardown(t, src2)
		d := drain(ctx, t, src2, []int{1, 2, 3}, 30*time.Second)
		got, openErr = d.ids, d.err
	}
	requireLoudOrDelivered(t, "restart before the first ack after the slot was dropped", openErr, got, []int{1, 2, 3},
		"postgres.source.start_position_lost")
}
