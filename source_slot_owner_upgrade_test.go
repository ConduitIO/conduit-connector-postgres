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
	"os"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// TestSlotOwnerUpgrade_FromV0284 is the second half of the upgrade check of #557
// (test/upgrade/run-owned-slot.sh): a source that ran on v0.28.4 has a position and a slot without any
// owner mark. Skipped unless CONDUIT_SLOT_OWNER_HANDOFF is set.
func TestSlotOwnerUpgrade_FromV0284(t *testing.T) {
	in := os.Getenv("CONDUIT_SLOT_OWNER_HANDOFF")
	if in == "" {
		t.Skip("CONDUIT_SLOT_OWNER_HANDOFF is not set; run test/upgrade/run-owned-slot.sh")
	}
	is := is.New(t)
	ctx := test.Context(t)
	b, err := os.ReadFile(in) //nolint:gosec // the harness's own temp file
	is.NoErr(err)
	var h struct {
		Table, Slot, Publication string
		Position                 json.RawMessage
	}
	is.NoErr(json.Unmarshal(b, &h))
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), logrepl.CleanupConfig{URL: test.RepmgrConnString, SlotName: h.Slot, PublicationName: h.Publication})
		_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+h.Table)
	})
	settings := []string{"logrepl.slotName", h.Slot, "logrepl.publicationName", h.Publication}

	// Another connector with the same slot name is deleted before the upgraded source ever ran: the slot
	// carries no owner mark, so it is kept (v0.28.4 dropped it, and the source lost its slot).
	other := newSlotOwnerSource(test.RepmgrConnString, h.Table, "other:pg", settings...)
	other.remove(ctx, t)
	is.True(slotExists(ctx, t, conn, h.Slot))

	// The upgraded source resumes from its v0.28.4 position with no opt-in: the position is its evidence.
	a := newSlotOwnerSource(test.RepmgrConnString, h.Table, "upgraded:pg", settings...)
	a.pos = opencdc.Position(h.Position)
	is.NoErr(a.open(ctx, t))
	t.Cleanup(func() { a.teardown(context.Background(), t) })
	_, err = conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (4, 'd')", h.Table))
	is.NoErr(err)
	is.Equal(a.readOne(ctx, t), int32(4))
	a.teardown(ctx, t)

	// A new connector with the same slot name and no position is refused.
	err = other.open(ctx, t)
	other.teardown(ctx, t)
	is.Equal(logrepl.CodeOf(err), logrepl.CodeSlotOwnedElsewhere)
	other.remove(ctx, t)
	is.True(slotExists(ctx, t, conn, h.Slot))

	// Deleting the upgraded source drops its slot: its run since the upgrade left owner marks. The
	// publication v0.28.4 created carries no owner tag, so it is kept (harmless, logged).
	a.remove(ctx, t)
	is.True(!slotExists(ctx, t, conn, h.Slot))
	is.True(publicationExists(ctx, t, conn, h.Publication))
}
