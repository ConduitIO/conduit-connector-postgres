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
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/source"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

func parseSourceConfig(t *testing.T, extra map[string]string) (*source.Config, error) {
	t.Helper()
	cfg := map[string]string{"url": "postgres://localhost:5432/db", "tables": "t"}
	for k, v := range extra {
		cfg[k] = v
	}
	src := NewSource()
	err := sdk.Util.ParseConfig(context.Background(), cfg, src.Config(), Connector.NewSpecification().SourceParams)
	if err != nil {
		return nil, err
	}
	return src.Config().(*source.Config), nil
}

// Upgrade: a pipeline written before logrepl.requireExistingSlot existed
// parses with it off, so the slot and publication are created on a fresh start
// exactly as before. Opting in is explicit and reaches the logrepl config.
func TestSource_RequireExistingSlot_DefaultOffAndMapped(t *testing.T) {
	is := is.New(t)

	conf, err := parseSourceConfig(t, nil)
	is.NoErr(err)
	is.True(!conf.LogreplRequireExistingSlot)

	conf, err = parseSourceConfig(t, map[string]string{"logrepl.requireExistingSlot": "true"})
	is.NoErr(err)
	is.True(conf.LogreplRequireExistingSlot)

	s := &Source{config: *conf}
	s.config.BatchSize = ptr(1)
	is.True(s.logreplConfig(nil, nil).RequireExistingSlot) // the setting reaches the iterator
	s.config.LogreplRequireExistingSlot = false
	is.True(!s.logreplConfig(nil, nil).RequireExistingSlot)
}

// Downgrade: the setting is unknown to the connector versions before it. The
// design left open whether an unknown key is refused or ignored; ignoring it
// would let a downgraded connector create the slot the operator said it must
// not create. This pins what the current parser does with an unknown key so a
// change in the SDK that started ignoring it fails here.
func TestSource_UnknownLogreplSetting_IsRefused(t *testing.T) {
	is := is.New(t)

	_, err := parseSourceConfig(t, map[string]string{"logrepl.requireExistingSlotTYPO": "true"})
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), "requireExistingSlotTYPO"))
}

// The two settings ask for opposite things; no start can satisfy both.
func TestConfig_RequireExistingSlot_ConflictsWithAllowWALGap(t *testing.T) {
	is := is.New(t)

	_, err := parseSourceConfig(t, map[string]string{
		"logrepl.requireExistingSlot": "true",
		"logrepl.allowWALGap":         "true",
	})
	is.True(err != nil)
	msg := err.Error()
	for _, want := range []string{source.CodeRequireExistingSlotConflict, "logrepl.requireExistingSlot", "logrepl.allowWALGap", "Fix:"} {
		is.True(strings.Contains(msg, want))
	}

	for name, extra := range map[string]map[string]string{
		"require only":  {"logrepl.requireExistingSlot": "true"},
		"allow only":    {"logrepl.allowWALGap": "true"},
		"neither (def)": nil,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseSourceConfig(t, extra)
			is.NoErr(err)
		})
	}
}
