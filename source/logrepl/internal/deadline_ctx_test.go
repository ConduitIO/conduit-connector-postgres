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

package internal

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/matryer/is"
)

// One deadline serves every receive of a status interval: the same context
// comes back, and it is the one that carries the deadline.
func TestDeadlineCtx_ReusesTheContextForOneDeadline(t *testing.T) {
	is := is.New(t)
	d := newDeadlineCtx(context.Background())
	defer d.close()

	deadline := time.Now().Add(time.Hour)
	first := d.get(deadline)
	for range 100 {
		is.True(d.get(deadline) == first) // the same context, not a new timer
	}
	got, ok := first.Deadline()
	is.True(ok)
	is.True(got.Equal(deadline))
}

// A new deadline gets a new context, and the old one is cancelled so its
// timer does not outlive it.
func TestDeadlineCtx_NewDeadlineReplacesAndCancelsTheOld(t *testing.T) {
	is := is.New(t)
	d := newDeadlineCtx(context.Background())
	defer d.close()

	first := d.get(time.Now().Add(time.Hour))
	second := d.get(time.Now().Add(2 * time.Hour))
	is.True(first != second)
	is.Equal(first.Err(), context.Canceled) // released, not leaked
	is.NoErr(second.Err())
}

// A context that expired is never handed out again as if it were live: the
// next call builds a fresh one, which, for a deadline that has passed, is
// done with DeadlineExceeded, exactly what a per-call WithDeadline returned.
func TestDeadlineCtx_ExpiredContextIsReplaced(t *testing.T) {
	is := is.New(t)
	d := newDeadlineCtx(context.Background())
	defer d.close()

	deadline := time.Now().Add(20 * time.Millisecond)
	first := d.get(deadline)
	<-first.Done()
	is.True(errors.Is(first.Err(), context.DeadlineExceeded))

	second := d.get(deadline)
	is.True(first != second)
	is.True(errors.Is(second.Err(), context.DeadlineExceeded))
}

// The parent's cancellation reaches the reused context, with the parent's
// error (the receive loop tells it from the status deadline by ctx.Err()).
func TestDeadlineCtx_ParentCancellationPropagates(t *testing.T) {
	is := is.New(t)
	parent, cancel := context.WithCancel(context.Background())
	d := newDeadlineCtx(parent)
	defer d.close()

	c := d.get(time.Now().Add(time.Hour))
	cancel()
	<-c.Done()
	is.Equal(c.Err(), context.Canceled)
	// Later calls do not resurrect it.
	is.True(errors.Is(d.get(time.Now().Add(time.Hour)).Err(), context.Canceled))
}

// close cancels the cached context and may be called twice.
func TestDeadlineCtx_CloseReleases(t *testing.T) {
	is := is.New(t)
	d := newDeadlineCtx(context.Background())
	c := d.get(time.Now().Add(time.Hour))
	d.close()
	d.close()
	is.Equal(c.Err(), context.Canceled)
}

// BenchmarkReceiveDeadline compares what the receive loop paid per message
// before (a context.WithDeadline and its cancel) with what it pays now (the
// cached context's lookup).
func BenchmarkReceiveDeadline(b *testing.B) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	deadline := time.Now().Add(time.Hour)

	b.Run("per-call-WithDeadline", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			ctx, c := context.WithDeadline(parent, deadline)
			_ = ctx
			c()
		}
	})
	b.Run("reused", func(b *testing.B) {
		d := newDeadlineCtx(parent)
		defer d.close()
		b.ReportAllocs()
		for range b.N {
			_ = d.get(deadline)
		}
	})
}
