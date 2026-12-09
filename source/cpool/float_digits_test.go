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

package cpool

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// fakeSession is a session whose extra_float_digits is val; a SET changes it
// only when setWorks (a pooler that swallows SET does not).
type fakeSession struct {
	val      string
	setWorks bool
	showErr  error
	sets     int
}

func (f *fakeSession) run(_ context.Context, sql string) (string, error) {
	switch {
	case strings.HasPrefix(sql, "SHOW"):
		return f.val, f.showErr
	case strings.HasPrefix(sql, "SET"):
		f.sets++
		if f.setWorks {
			f.val = floatDigitsWant
		}
		return "", nil
	}
	return "", errors.New("unexpected " + sql)
}

func TestPinFloatDigits(t *testing.T) {
	tests := []struct {
		name     string
		sess     fakeSession
		wantErr  bool
		wantSets int
	}{
		{"already 3", fakeSession{val: "3"}, false, 0},
		{"server 0, SET works", fakeSession{val: "0", setWorks: true}, false, 1},
		{"server 0, pooler swallows SET", fakeSession{val: "0"}, true, 1},
		{"SHOW fails", fakeSession{showErr: errors.New("boom")}, true, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := pinFloatDigits(context.Background(), tc.sess.run)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.sess.sets != tc.wantSets {
				t.Fatalf("SET ran %d times, want %d", tc.sess.sets, tc.wantSets)
			}
			if err != nil {
				var fe *FloatDigitsError
				if !errors.As(err, &fe) || !strings.HasPrefix(err.Error(), CodeFloatDigitsUnpinned) {
					t.Fatalf("error is not the coded refusal: %v", err)
				}
			}
		})
	}
}
