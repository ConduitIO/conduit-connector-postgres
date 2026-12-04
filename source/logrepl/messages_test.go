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
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-postgres/source/debezium"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

func TestMessagePolicy_RefusesByDefault(t *testing.T) {
	is := is.New(t)
	p := newMessagePolicy(false)
	err := p.handle(context.Background(), &pglogrepl.LogicalDecodingMessage{
		LSN: 0x16B3748, Prefix: "app.audit", Content: []byte("x"), Transactional: true})
	is.Equal(debezium.CodeOf(err), debezium.CodeLogicalMessageUnsupported)
	is.True(strings.Contains(err.Error(), `"app.audit"`))
	is.True(strings.Contains(err.Error(), "0/16B3748"))
	is.True(strings.Contains(err.Error(), "later release"))
	is.Equal(p.Skipped(), uint64(0))
}

func TestMessagePolicy_OptInSkipsAndCounts(t *testing.T) {
	is := is.New(t)
	p := newMessagePolicy(true)
	for range 3 {
		is.NoErr(p.handle(context.Background(), &pglogrepl.LogicalDecodingMessage{Prefix: "app.audit"}))
	}
	is.Equal(p.Skipped(), uint64(3))
}

func TestConfig_Validate_DebeziumCannotSnapshot(t *testing.T) {
	is := is.New(t)
	err := Config{Tables: []string{"t"}, Debezium: &debezium.Settings{}, WithSnapshot: true}.Validate()
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), "cannot snapshot"))
	is.NoErr(Config{Tables: []string{"t"}, Debezium: &debezium.Settings{}}.Validate())
}
