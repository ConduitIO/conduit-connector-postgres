// Copyright © 2022 Meroxa, Inc.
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

//go:build conduitchaos

package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/internal/chaospoint"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// compositeKey is the ledger key of a row of the key-order table below.
func compositeKey(m, z, a int64) string {
	return string(opencdc.StructuredData{"m": m, "z": z, "a": a}.Bytes())
}

// TestSnapshot_KillMidCompositeKeySnapshot: the snapshot of a table with a
// composite primary key is killed (SIGKILL) after four rows are durable and
// acked, with the fifth delivered but not durable. The restart resumes after
// the fourth row's key tuple and delivers the rest: every row, once, in key
// order, none missing (invariants 2 and 3).
//
// The table is declared (z, a, m) with PRIMARY KEY (m, z, a), so the attnum
// order, the column-name order and the key order all differ, and it holds
// several values of the second and third columns per value of the first, so
// a position or bound built in either of the other orders skips rows.
func TestSnapshot_KillMidCompositeKeySnapshot(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	replPool := requireChaosStack(t)
	regPool := test.ConnectPool(ctx, t, RegularConnString)

	table, err := randChaosName()
	is.NoErr(err)
	_, err = regPool.Exec(ctx, fmt.Sprintf(`CREATE TABLE %q (z smallint NOT NULL, a bigint NOT NULL, m int NOT NULL, v text, PRIMARY KEY (m, z, a))`, table))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = regPool.Exec(context.Background(), fmt.Sprintf(`DROP TABLE IF EXISTS %q`, table)) })

	var want []string // in key order
	for _, m := range []int64{-4, 0, 7} {
		for _, z := range []int64{-1, 3} {
			for _, a := range []int64{-9223372036854775808, 5, 9223372036854775807} {
				want = append(want, compositeKey(m, z, a))
			}
		}
	}
	for i := len(want) - 1; i >= 0; i-- { // inserted backwards: the heap order is not the key order
		var k map[string]int64
		is.NoErr(json.Unmarshal([]byte(want[i]), &k))
		m, z, a := k["m"], k["z"], k["a"]
		_, err := regPool.Exec(ctx, fmt.Sprintf(`INSERT INTO %q (z, a, m, v) VALUES ($1, $2, $3, 'x')`, table), z, a, m)
		is.NoErr(err)
	}

	slot, err := randChaosName()
	is.NoErr(err)
	pub, err := randChaosName()
	is.NoErr(err)
	t.Cleanup(func() {
		_, _ = replPool.Exec(context.Background(), "SELECT pg_drop_replication_slot($1) FROM pg_replication_slots WHERE slot_name=$1", slot)
		_, _ = replPool.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", pub))
	})
	ledgerPath := t.TempDir() + "/ledger.jsonl"

	spawn := func(run, total int, park string) *childProcess {
		env := []string{
			envRealChild + "=" + envValueTrue,
			envURL + "=" + RepmgrConnString,
			envTable + "=" + table,
			envSlot + "=" + slot,
			envPub + "=" + pub,
			envLedger + "=" + ledgerPath,
			envTotal + "=" + strconv.Itoa(total),
			envBatchSize + "=1", // snapshot.fetchSize is 1 too: every row is its own FETCH
			envRun + "=" + strconv.Itoa(run),
		}
		if park != "" {
			env = append(env, "PGCHAOS_PARK="+park)
		}
		return spawnChildWithEnv(t, env)
	}

	cp := spawn(1, 5, fmt.Sprintf("%s:%d", chaospoint.RecordSeen, 5))
	cp.waitForMarker(t, "OPENED", 30*time.Second)
	cp.waitForCount(t, "ACKED ", 4, 60*time.Second)
	cp.waitForMarker(t, "PARKED", 60*time.Second)
	cp.sigkill(t)
	is.Equal(ledgerKeys(t, ledgerPath), want[:4])

	cp2 := spawn(2, len(want)-4, "")
	cp2.waitForMarker(t, "RESUME ", 30*time.Second)
	cp2.waitForMarker(t, "DONE", 60*time.Second)
	cp2.waitExit(t, 30*time.Second)

	entries := b1ReadLedger(t, ledgerPath)
	is.Equal(ledgerKeys(t, ledgerPath), want) // every row, once, in key order
	is.Equal(FindGaps(entries), []uint64(nil))
	is.Equal(FindDuplicates(entries), []Duplicate(nil))
	for _, e := range entries {
		is.Equal(e.Op, "snapshot")
		is.Equal(e.Resumed, e.Run == 2)
	}
}
