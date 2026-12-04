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
	"reflect"
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// Invariant 3: whether a start may create a missing slot is decided in one
// place. Each row is a start state; the table is the contract.
func TestDecideMissingSlot_Table(t *testing.T) {
	saved := pglogrepl.LSN(0x10)
	for name, tc := range map[string]struct {
		c    CDCConfig
		want missingSlotDecision
	}{
		"fresh start creates":                          {CDCConfig{}, missingSlotCreate},
		"saved position refuses":                       {CDCConfig{LSN: saved}, missingSlotRefuseGap},
		"saved position, allowWALGap creates":          {CDCConfig{LSN: saved, AllowWALGap: true}, missingSlotCreate},
		"fresh start, required refuses":                {CDCConfig{RequireExistingSlot: true}, missingSlotRefuseRequired},
		"fresh start, required, allowWALGap refuses":   {CDCConfig{RequireExistingSlot: true, AllowWALGap: true}, missingSlotRefuseRequired},
		"saved position, required refuses with gap":    {CDCConfig{RequireExistingSlot: true, LSN: saved}, missingSlotRefuseGap},
		"saved position, required, allowWALGap refuse": {CDCConfig{RequireExistingSlot: true, LSN: saved, AllowWALGap: true}, missingSlotRefuseGap},
	} {
		t.Run(name, func(t *testing.T) {
			is.New(t).Equal(decideMissingSlot(tc.c), tc.want)
		})
	}
}

// The opener never issues CREATE_REPLICATION_SLOT when the decision is a
// refusal: a slot dropped after checkSlot's read is not created at the current
// WAL either. Function values compare by code pointer.
func TestSubscriptionOpener_RequireExistingSlot_NeverCreates(t *testing.T) {
	is := is.New(t)
	same := func(a, b any) bool { return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() }

	is.True(same(subscriptionOpener(CDCConfig{}), internal.CreateSubscription))                                           // a fresh start creates, as before
	is.True(same(subscriptionOpener(CDCConfig{RequireExistingSlot: true}), internal.OpenSubscription))                    // required: never
	is.True(same(subscriptionOpener(CDCConfig{RequireExistingSlot: true, AllowWALGap: true}), internal.OpenSubscription)) // allowWALGap does not override
}

func TestSlotMissingAndPublicationMissing_Messages(t *testing.T) {
	is := is.New(t)

	var miss error = newSlotMissingError("myslot", "0/2000")
	is.True(strings.HasPrefix(miss.Error(), "postgres.source.slot_missing: ")) // the code survives layers that keep only the string
	for _, want := range []string{`"myslot"`, "0/2000", "(logrepl.slotName)", "logrepl.requireExistingSlot", "--cutover", "Fix:"} {
		is.True(strings.Contains(miss.Error(), want))
	}
	is.Equal(CodeOf(miss), CodeSlotMissing)

	var pub error = newPublicationMissingError("mypub")
	is.True(strings.HasPrefix(pub.Error(), "postgres.source.publication_missing: "))
	for _, want := range []string{`"mypub"`, "(logrepl.publicationName)", "logrepl.requireExistingSlot", "Fix:"} {
		is.True(strings.Contains(pub.Error(), want))
	}
	is.Equal(CodeOf(pub), CodePublicationMissing)
}

// Every way an existing slot can be the wrong one is refused with
// postgres.source.slot_mismatch, and the right one is not.
func TestSlotMismatch_Table(t *testing.T) {
	for name, tc := range map[string]struct {
		h    internal.SlotHealth
		want string // substring of the message, "" for no refusal
	}{
		"logical pgoutput, same database": {internal.SlotHealth{SlotType: "logical", Plugin: "pgoutput", Database: "db", CurrentDatabase: "db"}, ""},
		"other plugin":                    {internal.SlotHealth{SlotType: "logical", Plugin: "test_decoding", Database: "db", CurrentDatabase: "db"}, `plugin "test_decoding"`},
		"other database":                  {internal.SlotHealth{SlotType: "logical", Plugin: "pgoutput", Database: "other", CurrentDatabase: "db"}, `database "other"`},
		"physical":                        {internal.SlotHealth{SlotType: "physical", CurrentDatabase: "db"}, "a physical slot"},
		"plugin and database both wrong":  {internal.SlotHealth{SlotType: "logical", Plugin: "wal2json", Database: "other", CurrentDatabase: "db"}, `plugin "wal2json"`},
		"empty type is not logical":       {internal.SlotHealth{CurrentDatabase: "db"}, "slot"},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			err := slotMismatch("myslot", tc.h)
			if tc.want == "" {
				is.True(err == nil)
				return
			}
			is.True(err != nil)
			is.Equal(err.Code, CodeSlotMismatch)
			msg := err.Error()
			is.True(strings.HasPrefix(msg, "postgres.source.slot_mismatch: "))
			for _, want := range []string{tc.want, `"myslot"`, "(logrepl.slotName)", "Fix:", "pgoutput"} {
				is.True(strings.Contains(msg, want))
			}
		})
	}
}
