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

package logrepl

import (
	"context"
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

// Invariant 3 (#508): on a server that cannot carry beacons every run holds
// its idle slot at the last acked record (and says so), fresh starts and
// opt-in runs included: the next start can prove the slot only by the saved
// position. A primary on Postgres 14+ caps the idle advance with its beacons
// instead. No database is touched on these paths.
func TestArmSlotIdentity_HoldsIdleAdvanceWithoutBeacons(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server internal.ServerInfo
		c      CDCConfig
		hold   bool
	}{
		{"postgres 13, fresh start", internal.ServerInfo{Version: 130023}, CDCConfig{SlotName: "s"}, true},
		{"postgres 13, allowUnverifiedSlot", internal.ServerInfo{Version: 130023}, CDCConfig{SlotName: "s", LSN: 1, AllowUnverifiedSlot: true}, true},
		{"standby", internal.ServerInfo{Version: 160000, InRecovery: true}, CDCConfig{SlotName: "s", LSN: 1}, true},
		{"primary 17 without identity", internal.ServerInfo{Version: 170000}, CDCConfig{SlotName: "s"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			var logs syncBuffer
			ctx := zerolog.New(&logs).WithContext(context.Background())
			sub := &internal.Subscription{}
			is.NoErr(armSlotIdentity(ctx, nil, tc.c, sub, slotIdentityCheck{outcome: identityCovered}, tc.server, func(string) {}))
			is.Equal(sub.HoldIdleAdvance, tc.hold)
			is.Equal(strings.Contains(logs.String(), string(CodeSlotIdentityUnsupported)), tc.hold)
		})
	}
}
