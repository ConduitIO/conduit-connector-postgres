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

import "testing"

func TestEffectiveCDCBatchSize(t *testing.T) {
	// Pinned as a literal: this is the shipped read size every CDC pipeline
	// gets, measured in ConduitIO/conduit's v0.21 CDC-parity suite. Moving it
	// changes memory per pipeline and lag in the 1,000-8,192 records/s band
	// (see the comment on DefaultCDCBatchSize), so a change must be deliberate.
	if DefaultCDCBatchSize != 8192 {
		t.Fatalf("DefaultCDCBatchSize = %d, want 8192", DefaultCDCBatchSize)
	}
	cases := []struct {
		name string
		in   int
		want int
	}{
		{name: "unset defaults to connector default", in: 0, want: DefaultCDCBatchSize},
		{name: "explicit size is kept", in: 500, want: 500},
		{name: "larger than default is kept", in: 16384, want: 16384},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveCDCBatchSize(tc.in); got != tc.want {
				t.Fatalf("effectiveCDCBatchSize(%d) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}
