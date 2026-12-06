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
	"fmt"
	"sync/atomic"

	"github.com/conduitio/conduit-connector-postgres/source/debezium"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pglogrepl"
)

// messagePolicy decides what the Debezium mode does with a logical decoding
// message (pg_logical_emit_message) that is not one of our own beacons.
//
// Debezium emits each to <prefix>.message; this version does not (planned
// for a later release), so the default is to stop with a coded error rather
// than let the pipeline run on without them (invariant 3: nothing is
// dropped without being delivered or refused). debezium.skipLogicalMessages
// is the loudly named opt-in: each skipped message is logged with its prefix
// and LSN and counted.
type messagePolicy struct {
	skip    bool
	skipped atomic.Uint64
}

func newMessagePolicy(skip bool) *messagePolicy { return &messagePolicy{skip: skip} }

// Skipped is how many messages the opt-in has skipped in this run.
func (p *messagePolicy) Skipped() uint64 { return p.skipped.Load() }

func (p *messagePolicy) handle(ctx context.Context, m *pglogrepl.LogicalDecodingMessage) error {
	// guard: logrepl-dbz-logical-message-refused tests=^TestMessagePolicy_RefusesByDefault$
	if !p.skip {
		return &debezium.Error{Code: debezium.CodeLogicalMessageUnsupported,
			Message: fmt.Sprintf("the database emitted a logical decoding message with prefix %q at LSN %s; Debezium writes it to its message topic and the Debezium mode of this connector cannot yet",
				m.Prefix, m.LSN),
			Fix: "The message is already in the WAL, so restarting reads it again and fails the same way; stopping new messages does not clear it. To continue, set debezium.skipLogicalMessages: true on the source and restart: the message is skipped, logged with its prefix and LSN, and not delivered anywhere (it is lost). Writing these messages to the message topic comes in a later release."}
	}
	n := p.skipped.Add(1)
	sdk.Logger(ctx).Warn().
		Str("code", string(debezium.CodeLogicalMessageUnsupported)).
		Str("prefix", m.Prefix).
		Stringer("lsn", m.LSN).
		Bool("transactional", m.Transactional).
		Int("content_bytes", len(m.Content)).
		Uint64("skipped_total", n).
		Msg("debezium.skipLogicalMessages is on: skipping a logical decoding message, which is NOT delivered")
	return nil
}
