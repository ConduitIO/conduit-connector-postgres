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
	"encoding/json"
	"os"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// keyChangeHandoff is what TestKeyChangeDowngrade_Write leaves for the
// release under test (test/downgrade/run-key-change.sh): one table and slot
// per delete position, because a release that reads one position may move
// its slot past the other.
type keyChangeHandoff struct {
	Table, Slot, Publication string
	// Position is the delete of a key change: in "first", a key change that
	// is the first change of its transaction; in "mid", one in the middle.
	Position json.RawMessage
}

// TestKeyChangeDowngrade_Write is the first half of the rollback check of #553
// (test/downgrade/run-key-change.sh): it runs the key changes of keyChangeRun
// with this build, twice, and writes the two delete positions with their
// tables and slots to CONDUIT_KEYCHANGE_HANDOFF. The slots and the tables are
// left for the release under test, which removes them. Skipped unless the
// variable is set.
func TestKeyChangeDowngrade_Write(t *testing.T) {
	out := os.Getenv("CONDUIT_KEYCHANGE_HANDOFF")
	if out == "" {
		t.Skip("CONDUIT_KEYCHANGE_HANDOFF is not set; run test/downgrade/run-key-change.sh")
	}
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	handoff := map[string]keyChangeHandoff{}
	for name, idx := range map[string]int{"first": 1, "mid": 4} {
		table := test.RandomIdentifier(t) + "_" + name
		ckExecf(ctx, t, conn, "CREATE TABLE %s (id int PRIMARY KEY, v text)", table)
		h := keyChangeHandoff{Table: table, Slot: "s_" + table, Publication: "p_" + table}
		if len(h.Slot) > 63 {
			h.Slot, h.Publication = h.Slot[len(h.Slot)-63:], h.Publication[len(h.Publication)-63:]
		}
		s := NewSource()
		is.NoErr(sdk.Util.ParseConfig(ctx, map[string]string{
			"url": test.RepmgrConnString, "tables": table, "snapshotMode": "never", "cdcMode": "logrepl",
			"logrepl.slotName": h.Slot, "logrepl.publicationName": h.Publication, "logrepl.withAvroSchema": "false",
		}, s.Config(), Connector.NewSpecification().SourceParams))
		is.NoErr(s.Open(ctx, nil))
		keyChangeRun(ctx, t, conn, table)
		recs := readNThroughMiddleware(ctx, t, s, 7)
		is.Equal(opsOf(t, recs), []string{
			"create id=1", "delete id=1", "create id=10",
			"create id=5", "delete id=5", "create id=50",
			"create id=7",
		})
		is.NoErr(s.Teardown(ctx)) // nothing acked
		h.Position = json.RawMessage(recs[idx].Position)
		handoff[name] = h
	}
	b, err := json.Marshal(handoff)
	is.NoErr(err)
	is.NoErr(os.WriteFile(out, b, 0o600)) //nolint:gosec // the harness's own temp file (run-key-change.sh)
	t.Logf("handoff: %s", b)
}
