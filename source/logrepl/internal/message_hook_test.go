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
	"encoding/binary"
	"errors"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

func logicalMsg(transactional bool, lsn pglogrepl.LSN, prefix, content string) []byte {
	b := []byte{'M', 0}
	if transactional {
		b[1] = 1
	}
	b = binary.BigEndian.AppendUint64(b, uint64(lsn))
	b = append(b, prefix...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(len(content))) //nolint:gosec // test content is short
	return append(b, content...)
}

// TestSubscription_ForeignMessageStopsTheStream: a logical decoding message
// that is not our beacon reaches OnMessage, and the hook's error stops the
// stream. A beacon prefix never reaches it, and without a hook the message is
// ignored as before.
func TestSubscription_ForeignMessageStopsTheStream(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	handler := func(context.Context, pglogrepl.Message, pglogrepl.LSN) (pglogrepl.LSN, error) {
		t.Fatal("a message is not a change: the handler must not see it")
		return 0, nil
	}

	var got []string
	stop := errors.New("stop")
	s := &Subscription{Handler: handler, OnMessage: func(_ context.Context, m *pglogrepl.LogicalDecodingMessage) error {
		got = append(got, m.Prefix)
		return stop
	}}
	err := s.handleXLogData(ctx, xlog(100, logicalMsg(true, 100, "app.audit", "x")))
	is.True(errors.Is(err, stop))
	is.Equal(got, []string{"app.audit"})

	// Our own beacon prefix is never handed to the hook.
	is.NoErr(s.handleXLogData(ctx, xlog(200, logicalMsg(true, 200, BeaconPrefix, "x"))))
	is.Equal(len(got), 1)

	// No hook: ignored, as in the default mode.
	s = &Subscription{Handler: handler}
	is.NoErr(s.handleXLogData(ctx, xlog(300, logicalMsg(false, 300, "app.audit", "x"))))
}
