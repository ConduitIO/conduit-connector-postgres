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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestMain treats every Open with no position in this package as a first
// start, as if Conduit had called LifecycleOnCreated before it: most tests
// open a new source directly. The tests of the start_position_lost refusal
// clear it (asConduitRestart).
func TestMain(m *testing.M) {
	assumeFirstStart = true
	os.Exit(m.Run())
}

// asConduitRestart makes Open with no position behave as in production for
// the rest of the test: a first start only after LifecycleOnCreated. Tests
// that call it must not run in parallel.
func asConduitRestart(t *testing.T) {
	t.Helper()
	assumeFirstStart = false
	t.Cleanup(func() { assumeFirstStart = true })
}

// assumeFirstStart turns the start_position_lost refusal off; production code
// must never set it.
func TestAssumeFirstStartOnlyAssignedInTests(t *testing.T) {
	assign := regexp.MustCompile(`\bassumeFirstStart\s*=[^=]`)
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(src), "\n") {
			if code, _, _ := strings.Cut(line, "//"); assign.MatchString(code) {
				t.Errorf("%s:%d assigns assumeFirstStart outside a _test.go file: %s", f, i+1, strings.TrimSpace(line))
			}
		}
	}
}
