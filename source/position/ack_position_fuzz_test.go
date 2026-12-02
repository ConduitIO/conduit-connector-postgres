// Copyright © 2024 Meroxa, Inc.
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

package position

import (
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
)

// FuzzParseAckPosition is a differential fuzz of ParseAckPosition against
// ParseSDKPosition over arbitrary bytes: both must succeed or fail together,
// fail with the same text, and on success agree on the type, the LSN, the
// commit LSN and the sequence. ParseAckPosition must never panic. The seeds
// run in the normal `go test`.
func FuzzParseAckPosition(f *testing.F) {
	for _, tables := range []int{1, 10, 50} {
		p := Position{Type: TypeCDC, LastLSN: "0/16B3A10", TxCommitLSN: "0/16B3A20", TxSeq: 7,
			SlotIdentity: strings.Repeat("ab", 32), SystemIdentifier: "7396118419123456789", Timeline: 1,
			TxXid: 4242, TxCommitTime: 1767225600000000, LowKeyGapChecked: true,
			SchemaHistory: SchemaHistories{}}
		for i := range tables {
			p.SchemaHistory[fmt.Sprintf("public.t%d", i)] = []SchemaVersion{
				{ColumnSetHash: strings.Repeat("a", 64), FirstSeenLSN: "0/16B3A10"}, {ColumnSetHash: strings.Repeat("b", 64)}}
		}
		f.Add([]byte(p.ToSDKPosition()))

		// Version 6 (#482): one short hash per table, no first_seen_lsn.
		v6 := p
		v6.SchemaHistory = SchemaHistories{}
		for i := range tables {
			v6.SchemaHistory[fmt.Sprintf("public.t%d", i)] = []SchemaVersion{{ColumnSetHash: strings.Repeat("c", ShortHashLen)}}
		}
		f.Add([]byte(v6.ToSDKPosition()))
	}
	for _, s := range []string{
		``, `null`, `{}`, `{`, `[1]`, `7`, `not json`,
		`{"type":1,"snapshots":{"public.a":{"last_read":4,"snapshot_end":9,"from_min":true}}}`,
		`{"type":2,"last_lsn":"0/0"}`,
		`{"version":6,"type":2,"last_lsn":"0/1","schema_history":{"public.a":[{"hash":"3f9a0c1d2b4e5f60"}]}}`,
		`{"version":6,"type":2,"last_lsn":"0/1","schema_history":{"public.a":[{"hash":"3f9a0c1d2b4e5f60","first_seen_lsn":"0/1"}]}}`,
		`{"version":7,"type":2,"last_lsn":"0/1","schema_history":{"public.a":[{"hash":"3f9a0c1d2b4e5f60"}]}}`,
		`{"type":2,"last_lsn":"0/16B3`,
		`{"type":2,"last_lsn":"0/1","schema_history":{"a":[{"hash":"x"`,
		`{"last_lsn":"0/1","tx_seq":3,"type":2,"tx_commit_lsn":"0/2"}`,
		`{"type":2,"type":1,"last_lsn":"0/1","last_lsn":"0/2"}`,
		`{"type":2,"last_lsn":"0/1","schema_history":{"a":[]},"schema_history":5}`,
		" \n{ \"type\" : 2 ,\t\"last_lsn\" : \"0/1\" } \r\n",
		`{"type":2,"last_lsn":"0\/1","type":2}`,
		`{"type":2,"last_lsn":"0/1","schema_history":{"a\"bé\ud800":[{"hash":"x\n"}]}}`,
		`{"type":2,"last_lsn":"0/1","tx_seq":18446744073709551616}`,
		`{"type":2,"last_lsn":"0/1","tx_seq":18446744073709551615,"timeline":2147483648}`,
		`{"type":9223372036854775808,"last_lsn":"0/1"}`,
		`{"type":-1,"last_lsn":"0/1","tx_seq":-1,"timeline":-2147483648,"tx_commit_time":-9223372036854775808}`,
		`{"type":2,"last_lsn":"0/1","tx_seq":01}`,
		`{"type":2,"last_lsn":"0/1","tx_seq":1e2}`,
		`{"TYPE":2,"LAST_LSN":"0/1"}`,
		`{"type":2,"last_lsn":null,"schema_history":null}`,
		"{\"type\":2,\"last_lsn\":\"0/\xff1\"}",
	} {
		f.Add([]byte(s))
	}

	f.Fuzz(func(t *testing.T, b []byte) {
		agreeWithFullParse(t, opencdc.Position(b))
	})
}
