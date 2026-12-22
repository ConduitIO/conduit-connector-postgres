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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// The reproduction of review F1 on #558 (#511): source A on t1 is deleted
// while an unrelated logical slot exists in the database, so the delete keeps
// A's publication (any remaining slot may stream from it). Source B is then
// created with the same publication name on t2. Before #511 B started on the
// kept publication, which publishes only t1, and read nothing of t2, with
// only a warning that the publication already existed. It must refuse to
// start instead, naming t2.
func TestPublicationCoverage_RecreatedOnOtherTable_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn, t1 := slotOwnerSetup(ctx, t)
	test.CreateReplicationSlot(t, conn, fmt.Sprintf("unrelated_%d", time.Now().UnixNano()))

	a := newSlotOwnerSource(url, t1, "pipeline-a:pg")
	is.NoErr(a.open(ctx, t))
	insertRow(ctx, t, conn, t1, 1)
	is.Equal(a.readOne(ctx, t), int64(1))
	a.teardown(ctx, t)
	a.remove(ctx, t)
	is.True(!slotExists(ctx, t, conn, "conduitslot"))
	is.True(publicationExists(ctx, t, conn, "conduitpub")) // kept: the unrelated slot may use it

	t2 := test.SetupEmptyTestTable(ctx, t, conn)
	b := newSlotOwnerSource(url, t2, "pipeline-b:pg")
	err := b.open(ctx, t)
	b.teardown(ctx, t)
	is.True(err != nil) // before #511: B started and read 0 records of t2
	is.Equal(logrepl.CodeOf(err), logrepl.CodePublicationMismatch)
	is.True(strings.Contains(err.Error(), t2))
	is.True(strings.Contains(err.Error(), "logrepl.publicationName"))
}
