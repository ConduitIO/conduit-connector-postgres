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
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// TestCDCIterator_Teardown_ReleasesBlockedFlush reproduces #481 without a
// database. The consumer has stopped reading, the batch channel is full and a
// flush (the timer's) is blocked sending on it while holding recordBatchLock.
// The subscription goroutine then reaches addToBatch (Handle) and waits for
// that lock, so Subscription.Run cannot exit and Teardown waits for its ctx
// deadline. Teardown must release both, send nothing new and ack nothing.
func TestCDCIterator_Teardown_ReleasesBlockedFlush(t *testing.T) {
	is := is.New(t)
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	out := make(chan []opencdc.Record, 1)
	// The consumer's backlog: the channel is full, so every further send blocks.
	out <- []opencdc.Record{{Position: opencdc.Position("delivered")}}

	h := NewCDCHandler(context.Background(), internal.NewRelationSet(), nil, out, false,
		100, time.Hour, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	rec := opencdc.Record{Position: opencdc.Position("pending")}

	// Records the timer's flush holds.
	h.addToBatch(context.Background(), rec)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // the flush timer's goroutine
		defer wg.Done()
		h.flush(context.Background())
	}()
	// Wait until the flush is blocked inside its select, holding the lock.
	deadline := time.Now().Add(5 * time.Second)
	for h.recordBatchLock.TryLock() {
		h.recordBatchLock.Unlock()
		is.True(time.Now().Before(deadline))
		time.Sleep(time.Millisecond)
	}
	go func() { // the subscription goroutine
		defer wg.Done()
		h.addToBatch(context.Background(), rec)
	}()
	time.Sleep(50 * time.Millisecond) // let it reach the lock

	it := &CDCIterator{handler: h}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	start := time.Now()
	is.NoErr(it.Teardown(ctx))
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("flush and Handle still blocked after Teardown (#481)")
	}
	is.True(time.Since(start) < 5*time.Second)

	// Nothing new was delivered: only the pre-filled batch is in the channel,
	// and the undelivered records stay in the handler for replay.
	is.Equal(len(out), 1)
	is.Equal(len((<-out)), 1)
	h.recordBatchLock.Lock()
	is.Equal(len(h.recordBatch), 2)
	h.recordBatchLock.Unlock()
}
