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
	"errors"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// NewCDCIterator builds the handler, whose flush timer goroutine starts at
// construction and runs until Stop or the ctx passed in ends. A start that
// fails after the handler exists (here: after the slot was armed) used to
// tear the subscription down but leave that goroutine running for the life of
// the connector's context. Needs the test Postgres on port 5433.
func TestNewCDCIterator_EarlyError_StopsFlushTimer(t *testing.T) {
	ctx := test.Context(t)
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	is := is.New(t)
	pool, table := slotIDSetup(ctx, t)

	// Taken after the pool exists and before the start under test, so only
	// goroutines the failed start leaves behind are reported.
	before := goleak.IgnoreCurrent()

	errInjected := errors.New("injected failure after the slot was armed")
	afterSlotArmed = func() error { return errInjected }
	t.Cleanup(func() { afterSlotArmed = nil })

	// ctx stays live for the whole check: the goroutine must exit because
	// the failed start stopped the handler, not because ctx ended.
	_, err := NewCDCIterator(ctx, pool, CDCConfig{
		SlotName:        table,
		TableKeys:       map[string]string{table: "id"},
		PublicationName: table,
		Tables:          []string{table},
		BatchSize:       100,
	})
	is.True(errors.Is(err, errInjected))
	afterSlotArmed = nil

	goleak.VerifyNone(t, before)
}
