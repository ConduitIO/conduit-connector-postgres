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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Slot ownership (#557, docs/design-documents/20261222-slot-ownership.md).
//
// Every source defaults to the slot conduitslot, so two sources on one
// database can name the same slot. A source must therefore never take over or
// drop a slot it cannot prove it owns. The proof is the slot itself: every
// slot identity beacon a source writes also carries, outside its MAC, the
// slot's name and an owner tag derived from the Conduit connector ID
// (";s=<slot>;o=<tag>"). A beacon is decoded only by a slot that existed
// when it was written, and only a run that holds the slot writes one into it
// (Beacons.checkHeld), so the last owner tag a slot still decodes names the
// source that used it last. A slot created by anyone else holds none.
//
// The tag is not secret (anyone who knows the connector ID can compute it);
// it binds the slot to a connector, it does not authenticate one. It is a
// hash so that no pipeline or connector name is written into the WAL.

// ownerTagDomain separates owner tags from every other hash of a connector ID.
const ownerTagDomain = "conduit.postgres.slot_owner/v1"

// publicationTagDomain separates publication owner tags from slot owner tags.
const publicationTagDomain = "conduit.postgres.publication_owner/v1"

// PublicationCommentPrefix starts the comment the connector puts on a
// publication it created (COMMENT ON PUBLICATION), followed by the owner tag.
const PublicationCommentPrefix = "conduit.postgres.owner v=1 o="

// ownerMarkTimeout bounds the owner mark written when a stream stops.
const ownerMarkTimeout = 5 * time.Second

// OwnerTag is the owner tag of slot for the Conduit connector ownerID: the
// first 32 hex digits of SHA-256 over a domain, the connector ID and the slot
// name. An empty ownerID has no tag: nothing written without one can be
// claimed later.
func OwnerTag(ownerID, slot string) string {
	return tag(ownerTagDomain, ownerID, slot)
}

// PublicationOwnerTag is the tag the connector writes into the comment of a
// publication it created for ownerID.
func PublicationOwnerTag(ownerID, publication string) string {
	return tag(publicationTagDomain, ownerID, publication)
}

func tag(domain, ownerID, name string) string {
	if ownerID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(domain + "\x00" + ownerID + "\x00" + name))
	return hex.EncodeToString(sum[:])[:32]
}

// ownerFields are the plain fields a beacon of slot carries for an owner tag.
// They are appended after the MAC, which does not cover them: v0.28.4 and
// earlier skip fields they do not know, so they still verify the beacon.
func ownerFields(slot, tag string) string {
	if tag == "" {
		return ""
	}
	return ";s=" + slot + ";o=" + tag
}

// ownerOf returns the owner tag a beacon's content names for slot, or "".
func ownerOf(content []byte, slot string) string {
	var s, o string
	for _, field := range strings.Split(string(content), ";") {
		k, v, _ := strings.Cut(field, "=")
		switch k {
		case "s":
			s = v
		case "o":
			o = v
		}
	}
	if s != slot {
		return ""
	}
	return o
}

// SetOwner sets the owner tag this run's beacons carry (OwnerTag). Call it
// before the first Emit.
func (b *Beacons) SetOwner(tag string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.owner = tag
}

// EmitOwnerMark writes one more beacon while the stream still holds the slot,
// when it is about to stop. While records flow, acks move the slot's
// confirmed_flush_lsn past the last beacon, so without it the stopped slot
// might decode no owner tag and a later delete could not prove it owns the
// slot (it would keep it). The beacon certifies only what an earlier beacon
// of this run already did (the last received r, or the stamp's), so it
// vouches for nothing new. A no-op without an owner tag.
func (b *Beacons) EmitOwnerMark(ctx context.Context) error {
	b.mu.Lock()
	owner := b.owner
	b.mu.Unlock()
	if owner == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, ownerMarkTimeout)
	defer cancel()
	covered := maxLSN(pglogrepl.LSN(b.cap.Load()), pglogrepl.LSN(b.preStreamLimit.Load()))
	return b.emitCovering(ctx, covered)
}

// ErrSlotActive is returned by FindSlotOwner for a slot that a walsender
// holds: it cannot be peeked, and it is in use by someone.
var ErrSlotActive = errors.New("replication slot is in use")

// SlotHolder describes the backend that holds an active slot.
type SlotHolder struct {
	PID     int32
	AppName string
}

// SlotState is what ReadSlotHolder reads about a slot.
type SlotState struct {
	// Exists: there is a slot of that name (slot names are cluster-wide).
	Exists bool
	// Elsewhere: it is not a logical slot of the current database, so it is
	// not this connector's whoever made it.
	Elsewhere bool
	// Holder is the walsender that streams from it, nil when inactive.
	Holder *SlotHolder
	// ConfirmedFlushLSN is the slot's confirmed_flush_lsn as read in the
	// same row as Holder, 0 when it is NULL (a physical slot, or an
	// invalidated logical one). An inactive slot's confirmed_flush_lsn does
	// not move, so a slot of the same name found later with a higher one is
	// another slot, or one another client consumed (review R1 on #558).
	ConfirmedFlushLSN pglogrepl.LSN
}

// ReadSlotHolder reads whether slot exists, whether it is a logical slot of
// the current database, and which walsender holds it, if any.
func ReadSlotHolder(ctx context.Context, pool *pgxpool.Pool, slot string) (SlotState, error) {
	var active, here bool
	var pid *int32
	var app, confirmed *string
	err := pool.QueryRow(ctx, `
		SELECT s.active, s.active_pid, a.application_name,
		       s.slot_type = 'logical' AND s.database IS NOT DISTINCT FROM current_database(),
		       s.confirmed_flush_lsn::text
		FROM pg_replication_slots s LEFT JOIN pg_stat_activity a ON a.pid = s.active_pid
		WHERE s.slot_name = $1`, slot).Scan(&active, &pid, &app, &here, &confirmed)
	if errors.Is(err, pgx.ErrNoRows) {
		return SlotState{}, nil
	}
	if err != nil {
		return SlotState{}, fmt.Errorf("failed to read replication slot %q: %w", slot, err)
	}
	st := SlotState{Exists: true, Elsewhere: !here}
	if confirmed != nil {
		if st.ConfirmedFlushLSN, err = pglogrepl.ParseLSN(*confirmed); err != nil {
			return SlotState{}, fmt.Errorf("failed to parse confirmed_flush_lsn %q of replication slot %q: %w", *confirmed, slot, err)
		}
	}
	if !active {
		return st, nil
	}
	h := &SlotHolder{}
	if pid != nil {
		h.PID = *pid
	}
	if app != nil {
		h.AppName = *app
	}
	st.Holder = h
	return st, nil
}

// FindSlotOwner returns the owner tag of the last beacon of slot that the
// slot still decodes, or "" when it decodes none (a slot this connector did
// not create, or one it last used before v0.28.5). It peeks (never consumes)
// the slot from its confirmed_flush_lsn to the current end of the WAL, so
// the slot must not be in use; ctx bounds it. The connecting role needs the
// REPLICATION attribute, and the server must carry beacons
// (ServerInfo.BeaconsSupported).
func FindSlotOwner(ctx context.Context, pool *pgxpool.Pool, slot, publication string) (string, error) {
	needle := []byte(";s=" + slot + ";o=")
	var data []byte
	err := pool.QueryRow(ctx, `
		SELECT data
		FROM pg_logical_slot_peek_binary_changes($1, NULL, NULL,
		     'proto_version', '1', 'publication_names', $2, 'messages', 'true')
		     WITH ORDINALITY AS c(lsn, xid, data, n)
		WHERE get_byte(data, 0) = 77 AND position($3::bytea IN data) > 0
		ORDER BY n DESC
		LIMIT 1`,
		slot, publication, needle).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		if IsPgSlotActiveErr(err) {
			return "", fmt.Errorf("%w: %w", ErrSlotActive, err)
		}
		return "", fmt.Errorf("failed to peek replication slot %q for its owner: %w", slot, err)
	}
	msg, err := pglogrepl.Parse(data)
	if err != nil {
		return "", nil
	}
	m, ok := msg.(*pglogrepl.LogicalDecodingMessage)
	if !ok || m.Prefix != BeaconPrefix || !m.Transactional {
		return "", nil
	}
	return ownerOf(m.Content, slot), nil
}

// ResumeOwner returns the owner tag that decides whether a start with a saved
// position may stream from slot (review F3 on #558): the last owner tag the
// slot decodes, or mine as soon as the first one it decodes is mine. The
// first owner tag after confirmed_flush_lsn was written by whoever streamed
// from the slot while it was there (a beacon, or the mark at its stop), so a
// slot this connector used decodes mine first, usually within the first
// round, and the slot is not read further.
// Anything else is read to the end of the WAL (in rounds, like FindBeacon),
// and the last tag decides: a slot this connector took over decodes the
// previous owner's mark before its own. "" when the slot decodes no owner
// tag (one last used before v0.28.5, or by a run whose stop mark failed).
// The slot must not be in use; ctx bounds the reads.
func ResumeOwner(ctx context.Context, pool *pgxpool.Pool, slot, publication, mine string) (string, error) {
	maxRows := findBeaconMaxRows
	for limit := min(findBeaconFirstRound, maxRows); ; limit = nextFindBeaconLimit(limit, maxRows) {
		tags, rows, err := ownerTagsRound(ctx, pool, slot, publication, &limit)
		if err != nil {
			return "", err
		}
		if len(tags) > 0 && tags[0] == mine {
			return mine, nil
		}
		if rows < int64(limit) {
			return lastTag(tags), nil // read to the end of the WAL
		}
		if limit >= maxRows {
			tags, _, err := ownerTagsRound(ctx, pool, slot, publication, nil)
			if err != nil {
				return "", err
			}
			return lastTag(tags), nil
		}
	}
}

func lastTag(tags []string) string {
	if len(tags) == 0 {
		return ""
	}
	return tags[len(tags)-1]
}

// ownerTagsRound is one peek of ResumeOwner, with upto_nchanges limit (nil:
// to the end of the WAL): the owner tags of slot's beacons in WAL order, and
// how many changes it returned.
func ownerTagsRound(ctx context.Context, pool *pgxpool.Pool, slot, publication string, limit *int) ([]string, int64, error) {
	needle := []byte(";s=" + slot + ";o=")
	var rows int64
	var candidates [][]byte
	err := pool.QueryRow(ctx, `
		SELECT count(*),
		       coalesce(array_agg(data ORDER BY n) FILTER (WHERE get_byte(data, 0) = 77 AND position($4::bytea IN data) > 0), '{}')
		FROM pg_logical_slot_peek_binary_changes($1, NULL, $2,
		     'proto_version', '1', 'publication_names', $3, 'messages', 'true')
		     WITH ORDINALITY AS c(lsn, xid, data, n)`,
		slot, limit, publication, needle).Scan(&rows, &candidates)
	if err != nil {
		if IsPgSlotActiveErr(err) {
			return nil, 0, fmt.Errorf("%w: %w", ErrSlotActive, err)
		}
		return nil, 0, fmt.Errorf("failed to peek replication slot %q for its owner: %w", slot, err)
	}
	var tags []string
	for _, data := range candidates {
		msg, err := pglogrepl.Parse(data)
		if err != nil {
			continue
		}
		m, ok := msg.(*pglogrepl.LogicalDecodingMessage)
		if !ok || m.Prefix != BeaconPrefix || !m.Transactional {
			continue
		}
		if tag := ownerOf(m.Content, slot); tag != "" {
			tags = append(tags, tag)
		}
	}
	return tags, rows, nil
}

// IsPgSlotActiveErr reports whether err is Postgres refusing to use a slot
// another process holds (SQLSTATE 55006, object_in_use).
func IsPgSlotActiveErr(err error) bool {
	var pgerr *pgconn.PgError
	return errors.As(err, &pgerr) && pgerr.Code == pgerrcode.ObjectInUse
}

// PublicationOwner returns the owner tag in the comment of publication, ""
// when it has none, and exists false when there is no such publication.
func PublicationOwner(ctx context.Context, pool *pgxpool.Pool, publication string) (tag string, exists bool, err error) {
	var comment *string
	err = pool.QueryRow(ctx,
		"SELECT obj_description(oid, 'pg_publication') FROM pg_publication WHERE pubname = $1",
		publication).Scan(&comment)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("failed to read publication %q: %w", publication, err)
	}
	if comment == nil || !strings.HasPrefix(*comment, PublicationCommentPrefix) {
		return "", true, nil
	}
	return strings.TrimPrefix(*comment, PublicationCommentPrefix), true, nil
}

// LogicalSlots lists the logical replication slots of the current database.
// Any of them may stream from a publication of the database.
func LogicalSlots(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, `
		SELECT slot_name::text FROM pg_replication_slots
		WHERE slot_type = 'logical' AND database = current_database()
		ORDER BY slot_name`)
	if err != nil {
		return nil, fmt.Errorf("failed to list replication slots: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
