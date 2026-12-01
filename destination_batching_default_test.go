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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/matryer/is"
)

// TestDestinationSpec_BatchingDefault guards the defaults set in
// NewDestination(). They are not cosmetic: the runtime applies defaults from the
// embedded spec, not from the struct, and the engine's own
// resolveDestinationBatching reads the pipeline's value first and THIS SPEC
// DEFAULT second. With no default here the SDK's own 0 applies, batching is off,
// and the engine hands the destination one record per Write — one Postgres round
// trip per row, against a JDBC sink running batch.size=3000.
//
// It also keeps the size at or below the CDC source's read size, never above.
// arch-v2's funnel flushes on the first trigger it reaches, so a threshold
// ABOVE the source's read size is never reached by a single read and
// the batch waits out sdk.batch.delay instead, making throughput readSize/delay.
// 1000 is at or below source/logrepl's DefaultCDCBatchSize (8192), so every
// read reaches the threshold and is flushed whole. See
// docs/design-documents/20261129-funnel-flush-on-idle-and-the-ack-floor.md in
// ConduitIO/conduit.
func TestDestinationSpec_BatchingDefault(t *testing.T) {
	is := is.New(t)

	spec := Connector.NewSpecification()

	size := spec.DestinationParams["sdk.batch.size"]
	delay := spec.DestinationParams["sdk.batch.delay"]

	is.Equal(size.Default, "1000") // sdk.batch.size must default to 1000, the CDC read size

	d, err := time.ParseDuration(delay.Default)
	is.NoErr(err)
	is.Equal(d, 100*time.Millisecond) // sdk.batch.delay must default to 100ms

	// What the SDK actually applies to a config that sets neither parameter.
	// This, not the struct literal, is what a running pipeline gets.
	applied := config.Config{}.ApplyDefaults(spec.DestinationParams)
	is.Equal(applied["sdk.batch.size"], "1000")
	d, err = time.ParseDuration(applied["sdk.batch.delay"])
	is.NoErr(err)
	is.Equal(d, 100*time.Millisecond)
}

// TestDestinationSpec_BatchingNotLargerThanSourceRead is the invariant behind
// the number, stated so a later bump has to confront it. A destination default
// above the source's read size puts arch-v2 in the regime where no single read
// reaches the flush threshold, so the batch leaves only when the delay expires
// and throughput collapses to readSize/delay. Raising defaultBatchSize past
// DefaultCDCBatchSize means accepting that, and this test is where to argue it.
func TestDestinationSpec_BatchingNotLargerThanSourceRead(t *testing.T) {
	is := is.New(t)

	// The real constant, not a copy: a literal here kept passing when the
	// source default moved below 1000 (review of #480). The value itself is
	// pinned in source/logrepl's TestEffectiveCDCBatchSize, so a change to it
	// is still noticed there.
	is.True(defaultBatchSize <= logrepl.DefaultCDCBatchSize) // destination batch must not exceed the CDC read size
	is.True(defaultBatchDelay > 0)                           // a size-only default strands a partial batch
}
