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
	"github.com/conduitio/conduit-connector-postgres/source/dbzoffset"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// confirmTestSetting is a well-formed import setting; Validate does not
// connect to the database, so it never has to match one.
const confirmTestSetting = `{"format":"debezium-postgres/v1","connector":"c","database":"inventory",
"systemIdentifier":"7412345678901234567","plugin":"pgoutput","debeziumVersion":"3.2.4.Final","debeziumSlotName":"debezium",
"publicationName":"dbz_publication","tables":["public.orders"],
"identity":{"conduitSlotConsistentPoint":"0/16E0000","debeziumSlotFlushAtWait":"0/16E2000","conduitPublication":"v1:00"},
"offset":{"lsn_commit":24023064,"lsn":24023128,"txId":555,"messageType":"INSERT"}}`

// TestSource_ImportConfirmation_ParsedFromConfig is the #501 refusal through
// the SDK's config parsing, as Conduit hands the config over. The
// confirmation's key extends the setting's own key
// (logrepl.import.debeziumOffset.confirmNoSkippedRecords next to
// logrepl.import.debeziumOffset), so this also checks that both values reach
// the config, and that the refusal names every Debezium setting that can skip
// records.
func TestSource_ImportConfirmation_ParsedFromConfig(t *testing.T) {
	parse := func(t *testing.T, extra map[string]string) error {
		t.Helper()
		cfg := map[string]string{
			"url": "postgresql://127.0.0.1:5432/db", "tables": "orders",
			"cdcMode": "logrepl", "snapshotMode": "never", "logrepl.slotName": "conduitslot",
			"logrepl.import.debeziumOffset": confirmTestSetting,
		}
		for k, v := range extra {
			cfg[k] = v
		}
		// ParseConfig runs Validate, as Conduit's configure step does.
		src := Connector.NewSource()
		if err := sdk.Util.ParseConfig(context.Background(), cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
			return err
		}
		is.New(t).Equal(src.Config().(*source.Config).LogreplImportDebeziumOffset, confirmTestSetting) // the setting survives next to its child key
		return nil
	}

	t.Run("absent", func(t *testing.T) {
		is := is.New(t)
		err := parse(t, nil)
		is.Equal(dbzoffset.CodeOf(err), dbzoffset.CodeDeliveryUnconfirmed)
		for _, want := range []string{
			"errors.tolerance", "event.processing.failure.handling.mode",
			"producer.override.acks", "producer.acks", dbzoffset.ConfirmPath,
		} {
			is.True(strings.Contains(err.Error(), want)) // the fix names every setting
		}
	})
	t.Run("false", func(t *testing.T) {
		err := parse(t, map[string]string{dbzoffset.ConfirmPath: "false"})
		is.New(t).Equal(dbzoffset.CodeOf(err), dbzoffset.CodeDeliveryUnconfirmed)
	})
	t.Run("true", func(t *testing.T) {
		is.New(t).NoErr(parse(t, map[string]string{dbzoffset.ConfirmPath: "true"}))
	})
}
