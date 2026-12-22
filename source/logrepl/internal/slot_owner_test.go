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
	"testing"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// The owner fields sit after the MAC: a beacon that carries them still
// verifies with the v3 rules, which v0.28.4 and earlier use, so a rollback
// still proves the slot by them (#557).
func TestBeaconOwnerFields_StillVerify(t *testing.T) {
	is := is.New(t)
	key := NewSlotIdentity()
	tag := OwnerTag("pipeline:pg", "slot")
	c := []byte(beaconContent(key, "slot", "n1", 0x100, 0x100) + ownerFields("slot", tag))
	is.True(verifyBeacon(c, key, "slot", 0x100))
	is.Equal(ownerOf(c, "slot"), tag)
	is.Equal(ownerOf(c, "slot2"), "") // a beacon of another slot names no owner of this one
	is.Equal(ownerFields("slot", ""), "")
	is.Equal(ownerOf([]byte(beaconContent(key, "slot", "n1", 0x100, 0x100)), "slot"), "") // before v0.28.5
}

// EmitMessagePublic reports either variant: the bytea one writes the same
// messages, so revoking only the text one leaves owner tags forgeable.
func TestEmitMessagePublic_EitherVariant(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	pool := test.ConnectPool(ctx, t, url)
	var version int
	is.NoErr(pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))

	public, err := EmitMessagePublic(ctx, pool, version)
	is.NoErr(err)
	is.True(public) // the default grant

	_, err = pool.Exec(ctx, "REVOKE EXECUTE ON FUNCTION "+EmitMessageSignature(version)+" FROM PUBLIC")
	is.NoErr(err)
	public, err = EmitMessagePublic(ctx, pool, version)
	is.NoErr(err)
	is.True(public) // the bytea variant is still PUBLIC's

	_, err = pool.Exec(ctx, "REVOKE EXECUTE ON FUNCTION "+EmitMessageBytesSignature(version)+" FROM PUBLIC")
	is.NoErr(err)
	public, err = EmitMessagePublic(ctx, pool, version)
	is.NoErr(err)
	is.True(!public)
}
