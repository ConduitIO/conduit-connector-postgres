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

	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/test"
)

// forceCleanup is test teardown: it drops the slot and publication whoever
// created them (test.ForceDropReplication). logrepl.Cleanup keeps what it
// cannot prove the connector created (#557).
func forceCleanup(ctx context.Context, c logrepl.CleanupConfig) error {
	return test.ForceDropReplication(ctx, c.URL, c.SlotName, c.PublicationName)
}
