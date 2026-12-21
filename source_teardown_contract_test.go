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
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.uber.org/goleak"
)

// The SDK tears a source down by cancelling the context it gave to Open and
// the one it gave to Read, waiting for Open and the Read to return, and only
// then calling the connector's Teardown. A connector whose Read blocks on
// something that ignores that context makes Teardown fail with
// sdk.source.reader_not_stopped and skips its own Teardown, so the replication
// connection and the slot stay held. SDK v0.18.4 waited for Open and for the
// read-ahead goroutine only; since v0.18.5 the adapter also waits for a Read
// in passthrough mode, this connector's default
// (ConduitIO/conduit-connector-sdk#453).
//
// These tests run the real middleware chain (Connector.NewSource) against a
// live server. They hold the Open context open, as the engine does, and tear
// down while a ReadN is parked in each phase.

// teardownContractBound is how long Teardown and the parked ReadN get. The SDK
// waits 30 s before it gives up with reader_not_stopped, in both batching
// modes since v0.18.5; a connector that honours its context needs
// milliseconds.
const teardownContractBound = 10 * time.Second

// verifyNoLeaks fails the test if it leaves a goroutine behind. It registers a
// cleanup, which runs after the cleanups the test registered later (the pools
// of its helper connections), so only the source's own goroutines are judged.
func verifyNoLeaks(t *testing.T) {
	t.Helper()
	before := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, before) })
}

type teardownContractEnv struct {
	table      string
	config     func(extra map[string]string) map[string]string
	newSrc     func(t *testing.T, extra map[string]string) sdk.Source
	walsenders func(t *testing.T) int
}

func newTeardownContractEnv(t *testing.T) *teardownContractEnv {
	t.Helper()
	ctx := context.Background()
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	table := fmt.Sprintf("td_contract_%d", time.Now().UnixNano()%1000000000)
	if _, err := conn.Exec(ctx, "CREATE TABLE "+table+" (id bigint primary key, name text)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
	t.Cleanup(func() {
		_ = logrepl.Cleanup(context.Background(), logrepl.CleanupConfig{
			URL: test.RepmgrConnString, SlotName: table, PublicationName: table,
		})
	})

	sourceConfig := func(extra map[string]string) map[string]string {
		cfg := map[string]string{
			"url": test.RepmgrConnString + "&application_name=" + table, "tables": table, "cdcMode": "logrepl",
			"logrepl.slotName": table, "logrepl.publicationName": table,
			"sdk.schema.extract.key.enabled": "false", "sdk.schema.extract.payload.enabled": "false",
		}
		for k, v := range extra {
			cfg[k] = v
		}
		return cfg
	}
	return &teardownContractEnv{
		table:  table,
		config: sourceConfig,
		newSrc: func(t *testing.T, extra map[string]string) sdk.Source {
			t.Helper()
			src := Connector.NewSource()
			if err := sdk.Util.ParseConfig(ctx, sourceConfig(extra), src.Config(), Connector.NewSpecification().SourceParams); err != nil {
				t.Fatal(err)
			}
			return src
		},
		walsenders: func(t *testing.T) int {
			t.Helper()
			var n int
			err := conn.QueryRow(ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender' AND application_name = $1", table).Scan(&n)
			if err != nil {
				t.Fatal(err)
			}
			return n
		},
	}
}

// parkedReadN starts a ReadN on the context the engine would give it (a child
// of the Open context, cancelled by Teardown) and reports when it returned.
func parkedReadN(ctx context.Context, src sdk.Source) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := src.ReadN(ctx, 1)
		done <- err
	}()
	return done
}

// TestSource_Teardown_WhileReadNIsParked_ThroughSDKMiddleware: Teardown must
// return promptly, and release the walsender, while a ReadN is parked waiting
// for a change, in CDC mode and in both batching modes of the SDK.
func TestSource_Teardown_WhileReadNIsParked_ThroughSDKMiddleware(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		"passthrough": nil, // this connector pins sdk.batch.size and sdk.batch.delay to 0
		"read-ahead":  {"sdk.batch.size": "10", "sdk.batch.delay": "50ms"},
	} {
		t.Run(name, func(t *testing.T) {
			verifyNoLeaks(t)
			env := newTeardownContractEnv(t)
			src := env.newSrc(t, extra)

			// Invariant 7: Teardown drains and returns while the engine still holds the Open context.
			openCtx, cancelOpen := context.WithCancel(context.Background())
			defer cancelOpen()
			if err := src.Open(openCtx, nil); err != nil {
				t.Fatal(err)
			}
			read := parkedReadN(openCtx, src)
			time.Sleep(500 * time.Millisecond) // let the read park on an idle slot

			start := time.Now()
			tctx, cancel := context.WithTimeout(context.Background(), teardownContractBound)
			defer cancel()
			if err := src.Teardown(tctx); err != nil {
				t.Fatalf("Teardown: %v", err)
			}
			if took := time.Since(start); took > teardownContractBound {
				t.Fatalf("Teardown took %s", took)
			}
			select {
			case <-read:
			case <-time.After(teardownContractBound):
				t.Fatal("the parked ReadN did not return after Teardown")
			}
			time.Sleep(500 * time.Millisecond)
			if n := env.walsenders(t); n != 0 {
				t.Fatalf("%d walsenders left after Teardown", n)
			}
		})
	}
}

// TestSource_Teardown_WhileSnapshotReadNIsParked_ThroughSDKMiddleware: the same
// in the snapshot phase, with every snapshot record read and none acked, so the
// next ReadN waits at the ack barrier for the snapshot to finish.
func TestSource_Teardown_WhileSnapshotReadNIsParked_ThroughSDKMiddleware(t *testing.T) {
	verifyNoLeaks(t)
	ctx := context.Background()
	env := newTeardownContractEnv(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	if _, err := conn.Exec(ctx, "INSERT INTO "+env.table+" VALUES (1,'a'),(2,'b'),(3,'c')"); err != nil {
		t.Fatal(err)
	}
	src := env.newSrc(t, map[string]string{"sdk.batch.size": "10", "sdk.batch.delay": "50ms"})

	openCtx, cancelOpen := context.WithCancel(ctx)
	defer cancelOpen()
	if err := src.Open(openCtx, nil); err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	got := 0
	for got < 3 {
		recs, err := src.ReadN(rctx, 3-got)
		if err != nil {
			cancel()
			t.Fatalf("reading the snapshot: %v", err)
		}
		got += len(recs)
	}
	cancel()
	read := parkedReadN(openCtx, src) // nothing acked: parks at the barrier
	time.Sleep(500 * time.Millisecond)

	tctx, cancelT := context.WithTimeout(ctx, teardownContractBound)
	defer cancelT()
	start := time.Now()
	if err := src.Teardown(tctx); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	if took := time.Since(start); took > teardownContractBound {
		t.Fatalf("Teardown took %s", took)
	}
	select {
	case <-read:
	case <-time.After(teardownContractBound):
		t.Fatal("the parked ReadN did not return after Teardown")
	}
	time.Sleep(500 * time.Millisecond)
	if n := env.walsenders(t); n != 0 {
		t.Fatalf("%d walsenders left after Teardown", n)
	}
}

// TestSource_Teardown_WithoutOpenAndOpenAfterTeardown: Teardown on a source that
// never opened succeeds and leaves nothing behind, and the SDK refuses a later
// Open instead of starting a source nobody would tear down.
func TestSource_Teardown_WithoutOpenAndOpenAfterTeardown(t *testing.T) {
	verifyNoLeaks(t)
	env := newTeardownContractEnv(t)
	src := env.newSrc(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), teardownContractBound)
	defer cancel()
	if err := src.Teardown(ctx); err != nil {
		t.Fatalf("Teardown without Open: %v", err)
	}
	if err := src.Open(ctx, nil); err == nil {
		t.Fatal("Open after Teardown succeeded")
	}
	if n := env.walsenders(t); n != 0 {
		t.Fatalf("%d walsenders after a refused Open", n)
	}
}

// TestSource_Teardown_WhileOpenIsWaitingForTheSlot_ThroughSDKMiddleware: a
// source that resumes from a saved position waits for the slot's previous
// walsender to leave (up to 10 s). Teardown during that wait must cancel it
// through the Open context and return, with nothing left behind.
func TestSource_Teardown_WhileOpenIsWaitingForTheSlot_ThroughSDKMiddleware(t *testing.T) {
	verifyNoLeaks(t)
	ctx := context.Background()
	env := newTeardownContractEnv(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	extra := map[string]string{"snapshotMode": "never"}

	a := env.newSrc(t, extra)
	openA, cancelOpenA := context.WithCancel(ctx)
	defer cancelOpenA()
	if err := a.Open(openA, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO "+env.table+" VALUES (1, 'a')"); err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	recs, err := a.ReadN(rctx, 1)
	cancel()
	if err != nil || len(recs) != 1 {
		t.Fatalf("reading the first change: %d records, %v", len(recs), err)
	}
	pos := recs[0].Position
	t.Cleanup(func() {
		tctx, cancel := context.WithTimeout(context.Background(), teardownContractBound)
		defer cancel()
		_ = a.Teardown(tctx)
	})

	// A still holds the slot, so B's saved-position check waits for it.
	b := env.newSrc(t, extra)
	openB, cancelOpenB := context.WithCancel(ctx)
	defer cancelOpenB()
	opened := make(chan error, 1)
	go func() { opened <- b.Open(openB, pos) }()
	time.Sleep(time.Second)
	select {
	case err := <-opened:
		t.Skipf("B.Open returned before Teardown (%v); the slot wait was not exercised", err)
	default:
	}

	start := time.Now()
	tctx, cancelT := context.WithTimeout(ctx, teardownContractBound)
	defer cancelT()
	if err := b.Teardown(tctx); err != nil {
		t.Fatalf("B.Teardown: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("B.Teardown took %s while B.Open waited for the slot, want a prompt return", took)
	}
	select {
	case err := <-opened:
		if err == nil {
			t.Fatal("B.Open succeeded on a slot A still holds")
		}
	case <-time.After(teardownContractBound):
		t.Fatal("B.Open did not return after Teardown")
	}
	time.Sleep(500 * time.Millisecond)
	if n := env.walsenders(t); n != 1 {
		t.Fatalf("walsenders = %d after B's torn-down Open, want only A's", n)
	}
}

// TestSource_Teardown_DuringOpen_LeavesNothingBehind tears a source down at
// many points of Open (slot and publication creation, the identity check, the
// snapshot start, the stream start) and checks each time that Teardown returns,
// Open returns, no walsender is left on the slot and no goroutine outlives the
// source. Which point a delay lands on varies by machine; the sweep is wide so
// that every phase is hit by some delay.
func TestSource_Teardown_DuringOpen_LeavesNothingBehind(t *testing.T) {
	verifyNoLeaks(t)
	ctx := context.Background()
	env := newTeardownContractEnv(t)
	conn := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	if _, err := conn.Exec(ctx, "INSERT INTO "+env.table+" VALUES (1,'a'),(2,'b')"); err != nil {
		t.Fatal(err)
	}

	for _, mode := range []string{"initial", "never"} {
		for _, delay := range []time.Duration{0, time.Millisecond, 3 * time.Millisecond, 6 * time.Millisecond,
			10 * time.Millisecond, 15 * time.Millisecond, 25 * time.Millisecond, 40 * time.Millisecond,
			70 * time.Millisecond, 120 * time.Millisecond, 250 * time.Millisecond} {
			t.Run(fmt.Sprintf("%s/%s", mode, delay), func(t *testing.T) {
				src := env.newSrc(t, map[string]string{"snapshotMode": mode})
				openCtx, cancelOpen := context.WithCancel(ctx)
				defer cancelOpen()
				opened := make(chan error, 1)
				go func() { opened <- src.Open(openCtx, nil) }()
				time.Sleep(delay)

				tctx, cancel := context.WithTimeout(ctx, teardownContractBound)
				defer cancel()
				if err := src.Teardown(tctx); err != nil {
					t.Fatalf("Teardown: %v", err)
				}
				select {
				case <-opened:
				case <-time.After(teardownContractBound):
					t.Fatal("Open did not return after Teardown")
				}
				time.Sleep(200 * time.Millisecond)
				if n := env.walsenders(t); n != 0 {
					t.Fatalf("%d walsenders left after Teardown", n)
				}
			})
		}
	}
}

// stuckRead stands in for the connector's Read and ReadN with calls that
// ignore their context until released. Everything else, Open and Teardown
// included, goes to the real source. It sits under the SDK middleware, where
// the connector's own ReadN sits.
type stuckRead struct {
	sdk.Source
	entered     chan struct{}
	enterOnce   sync.Once
	release     chan struct{}
	releaseOnce sync.Once
	tornDown    atomic.Int32
}

func newStuckRead(src sdk.Source) *stuckRead {
	return &stuckRead{Source: src, entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *stuckRead) block() {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.release // ignores ctx
}

func (s *stuckRead) Read(context.Context) (opencdc.Record, error) {
	s.block()
	return opencdc.Record{}, context.Canceled
}

func (s *stuckRead) ReadN(context.Context, int) ([]opencdc.Record, error) {
	s.block()
	return nil, context.Canceled
}

func (s *stuckRead) Teardown(ctx context.Context) error {
	s.tornDown.Add(1)
	return s.Source.Teardown(ctx)
}

func (s *stuckRead) unblock() { s.releaseOnce.Do(func() { close(s.release) }) }

// idleRunStream is the engine's end of Run's stream: it sends no acks and
// takes any records, and its Recv returns io.EOF once closed.
type idleRunStream struct{ closed chan struct{} }

func (s idleRunStream) Client() pconnector.SourceRunStreamClient { return nil }
func (s idleRunStream) Server() pconnector.SourceRunStreamServer { return s }
func (s idleRunStream) Send(pconnector.SourceRunResponse) error  { return nil }
func (s idleRunStream) Recv() (pconnector.SourceRunRequest, error) {
	<-s.closed
	return pconnector.SourceRunRequest{}, io.EOF
}

// TestSource_Teardown_PassthroughReadIgnoringCancel_ThroughSDKAdapter: with
// this connector's default batching (passthrough), a ReadN that ignores its
// context makes Teardown return sdk.source.reader_not_stopped and skip the
// connector's Teardown, instead of closing the replication connection beside
// the live ReadN (ConduitIO/conduit-connector-sdk#453, fixed in SDK v0.18.5).
// With SDK v0.18.4 Teardown called the connector's Teardown after a minute
// and returned an uncoded error, and this test fails.
//
// The test drives the SDK's plugin adapter the way the engine does
// (Configure, Open, Run, Teardown) against a live server, with the
// connector's spec and its pinned middleware, and gives Teardown a context
// without a deadline, so it runs into the adapter's own 30 s bound. A
// Teardown context that expires first would not prove the fix: SDK v0.18.4's
// batch middleware also reports reader_not_stopped when handed an expired
// context. Once the ReadN returns, a second Teardown releases the walsender.
func TestSource_Teardown_PassthroughReadIgnoringCancel_ThroughSDKAdapter(t *testing.T) {
	verifyNoLeaks(t)
	env := newTeardownContractEnv(t)
	ctx := context.Background()

	stuck := newStuckRead(newSource())
	t.Cleanup(stuck.unblock)
	a := sdk.NewSourcePlugin(sdk.SourceWithMiddleware(stuck), pconnector.PluginConfig{}, Connector.NewSpecification().SourceParams)
	if _, err := a.Configure(ctx, pconnector.SourceConfigureRequest{Config: env.config(nil)}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Open(ctx, pconnector.SourceOpenRequest{}); err != nil {
		t.Fatal(err)
	}

	stream := idleRunStream{closed: make(chan struct{})}
	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(ctx, stream) }()
	select {
	case <-stuck.entered:
	case <-time.After(teardownContractBound):
		t.Fatal("Run did not call ReadN")
	}

	start := time.Now()
	_, err := a.Teardown(ctx, pconnector.SourceTeardownRequest{})
	took := time.Since(start)
	if code, ok := sdk.CodeFromError(err); !ok || code != sdk.CodeSourceReaderNotStopped {
		t.Fatalf("Teardown returned %v, want an error coded %s", err, sdk.CodeSourceReaderNotStopped)
	}
	if n := stuck.tornDown.Load(); n != 0 {
		t.Fatalf("the connector's Teardown ran %d times beside the live ReadN", n)
	}
	if took < 29*time.Second || took > 45*time.Second {
		t.Fatalf("Teardown took %s, want the SDK's 30 s bound", took)
	}
	select {
	case err := <-runErr:
		if code, _ := sdk.CodeFromError(err); code != sdk.CodeSourceReaderNotStopped {
			t.Fatalf("Run returned %v, want an error coded %s", err, sdk.CodeSourceReaderNotStopped)
		}
	case <-time.After(teardownContractBound):
		t.Fatal("Run did not return after Teardown")
	}
	if n := env.walsenders(t); n != 1 {
		t.Fatalf("%d walsenders after the skipped Teardown, want the source's one still held", n)
	}

	stuck.unblock()
	close(stream.closed)
	if _, err := a.Teardown(ctx, pconnector.SourceTeardownRequest{}); err != nil {
		t.Fatalf("second Teardown: %v", err)
	}
	if n := stuck.tornDown.Load(); n != 1 {
		t.Fatalf("the connector's Teardown ran %d times, want 1", n)
	}
	time.Sleep(500 * time.Millisecond)
	if n := env.walsenders(t); n != 0 {
		t.Fatalf("%d walsenders left after the second Teardown", n)
	}
}
