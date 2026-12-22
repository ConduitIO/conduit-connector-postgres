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
	"errors"
	"fmt"
	"time"

	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Slot ownership (#557, docs/design-documents/20261222-slot-ownership.md).
//
// A source takes over an existing slot on a fresh start, and drops a slot or
// a publication when it is deleted, only with proof that it is its own:
//
//   - the slot: the last owner tag the slot still decodes is this
//     connector's (internal.FindSlotOwner);
//   - the publication: its comment carries this connector's owner tag (the
//     connector wrote it when it created the publication), and no logical
//     slot of the database is left that could stream from it.
//
// A source with a saved position does not go through the fresh-start check:
// its position is the evidence, and the slot identity (#442) proves the slot
// is the position's.

const (
	// CodeSlotOwnedElsewhere: a fresh start (no saved position) found a slot
	// of the configured name that this connector cannot prove it created.
	CodeSlotOwnedElsewhere Code = "postgres.source.slot_owned_elsewhere"
	// CodeSlotTakeoverAccepted is the warning of a fresh start that takes
	// over such a slot because logrepl.allowSlotTakeover is set.
	CodeSlotTakeoverAccepted Code = "postgres.source.slot_takeover_accepted"
	// CodeCleanupSlotKept is the warning of a delete that leaves the slot in
	// place because it cannot prove the slot is this connector's.
	CodeCleanupSlotKept Code = "postgres.cleanup.slot_kept"
	// CodeStartPositionLost: the source opens with no saved position, this is
	// not the connector's first start, and its slot is gone.
	CodeStartPositionLost Code = "postgres.source.start_position_lost"
	// CodeCleanupPublicationKept is the warning of a delete that leaves the
	// publication in place.
	CodeCleanupPublicationKept Code = "postgres.cleanup.publication_kept"
)

// cleanupOwnerTimeout bounds the peek a delete makes to find the slot's owner.
const cleanupOwnerTimeout = 2 * time.Minute

// publicationNamePath is the config path of the publication setting.
const publicationNamePath = "logrepl.publicationName"

// checkSlotOwnerAndIdentity runs the fresh-start ownership check (checkFreshStartSlot), then
// the slot identity check (resolveSlotIdentity). slotExisted reports that the
// fresh start found the slot and accepted it.
func checkSlotOwnerAndIdentity(ctx context.Context, pool *pgxpool.Pool, c CDCConfig, server internal.ServerInfo) (slotExisted bool, ident slotIdentityCheck, err error) {
	st, err := checkFreshStartSlot(ctx, pool, c, server)
	if err != nil {
		return false, slotIdentityCheck{}, err
	}
	slotExisted = st.Exists
	ident, err = resolveSlotIdentity(ctx, pool, c, server)
	if err != nil {
		return slotExisted, ident, err
	}
	// Invariant 3 (review R1 on #558): the fresh start accepted the slot as
	// it was before the owner check, with this confirmed_flush_lsn. Nothing
	// moves an inactive slot, so a slot of the same name past it when the
	// start stamps it or the stream holds it (heldConfirmedLimit) was dropped
	// and created again, or consumed by another client, after the check:
	// streaming from it would skip what the checked slot held. Without this
	// the limit is whatever slot OpenSubscription finds, which accepts any.
	// guard: logrepl-fresh-start-accepted-slot-limit tests=^TestSlotOwner_SlotReplacedAfterOwnerCheck_Refused$
	if slotExisted {
		ident.confirmed, ident.confirmedRead = st.ConfirmedFlushLSN, true
	}
	return slotExisted, ident, checkResumeOwner(ctx, pool, c, server, ident)
}

// checkResumeOwner refuses a start with a saved position on a slot whose
// owner marks name another connector (review F3 on #558), unless
// AllowSlotTakeover. The identity check proves a slot is the position's only
// when it decodes the position's beacon; it also accepts a slot that has not
// moved past the position (identityCovered), which another source's slot
// can be after logrepl.slotName was changed to its name. A slot with no owner
// tag (last used before v0.28.5) is accepted: an upgrade resumes with no
// setting.
func checkResumeOwner(ctx context.Context, pool *pgxpool.Pool, c CDCConfig, server internal.ServerInfo, ident slotIdentityCheck) error {
	if c.Import != nil || !hasSavedPosition(c) || !server.BeaconsSupported() {
		return nil
	}
	switch ident.outcome {
	case identityBeacon, identityNotChecked:
		// The position's own beacon proves the slot, or there is no slot.
		return nil
	}
	timeout := c.IdentityCheckTimeout
	if timeout <= 0 {
		timeout = defaultIdentityCheckTimeout
	}
	mine := internal.OwnerTag(c.OwnerID, c.SlotName)
	pctx, cancel := context.WithTimeout(ctx, timeout)
	owner, err := internal.ResumeOwner(pctx, pool, c.SlotName, c.PublicationName, mine)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		// Fail closed: the check did not run.
		return newSlotOwnerCheckFailedError(c.SlotName, timeout, err)
	}
	// Invariant 3 (#557): a saved position does not make another source's
	// slot this one's. Streaming from it consumes that source's changes.
	// guard: logrepl-resume-foreign-slot-refused tests=^TestSlotOwner_ResumeOnOtherSourcesSlot_Refused$ pkgs=./
	if owner != "" && owner != mine {
		reason := fmt.Sprintf("its last owner mark is another Conduit source's (owner tag %s)", shortTag(owner))
		if !c.AllowSlotTakeover {
			return newSlotOwnedByOtherOnResumeError(c, reason)
		}
		sdk.Logger(ctx).Warn().
			Str("code", string(CodeSlotTakeoverAccepted)).
			Str("slot", c.SlotName).
			Msgf("SLOT TAKEOVER ACCEPTED (logrepl.allowSlotTakeover): replication slot %q is not this source's (%s), "+
				"and this source resumes from its saved position on it. The source that used it loses the changes "+
				"this source consumes, and its own restart is refused", c.SlotName, reason)
	}
	return nil
}

// newSlotOwnerCheckFailedError is CodeSlotIdentityCheckFailed for the owner
// check of a resume (review N4 on #558). A slot that carries no owner mark of
// this connector yet (every slot last used by v0.28.4 or earlier) is read to
// the end of the WAL it retains, since only the last mark decides: no shorter
// read can prove another source's mark is not further on. Measured on
// Postgres 17.5: about 1 GB of retained WAL in 15 seconds, so a backlog of
// tens of GB can outlast the default timeout of 10 minutes.
func newSlotOwnerCheckFailedError(slot string, timeout time.Duration, err error) *SlotError {
	e := newSlotIdentityCheckFailedError(slot, "the owner", timeout, err)
	e.Message += ". On a slot that carries no owner mark of this connector yet, which is every slot on the first start " +
		"after upgrading from v0.28.4 or earlier, the check reads every change the slot retains (about 1 GB of WAL " +
		"in 15 seconds), so a large backlog can take longer than the timeout. It is a one-time cost: the run that " +
		"follows marks the slot, and later checks stop at that mark"
	e.Fix = "Raise logrepl.slotIdentity.checkTimeout for this start, to well above the time the server needs to decode " +
		"the WAL the slot retains (pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) in pg_replication_slots; " +
		"for example 1h for tens of GB), and set it back once the source runs. " + e.Fix
	return e
}

func newSlotOwnedByOtherOnResumeError(c CDCConfig, reason string) *SlotError {
	return &SlotError{
		Code: CodeSlotOwnedElsewhere,
		Path: slotNamePath,
		Message: fmt.Sprintf("replication slot %q belongs to another source: %s. This source has a saved position and "+
			"would stream from it, consuming the other source's changes. The usual cause is logrepl.slotName changed to "+
			"the name of another source's slot", c.SlotName, reason),
		Fix: "Set `logrepl.slotName` back to this source's own slot. Only if you are certain this source should take " +
			"the slot over and nothing else uses it, start once with `logrepl.allowSlotTakeover: true` and remove the " +
			"setting afterwards",
	}
}

// checkFreshStartSlot runs checkSlotOwnership for a fresh start (no saved
// position, no import). The returned state's Exists reports that it accepted
// an existing slot, and its ConfirmedFlushLSN is where that slot was before
// the owner check. A start with a saved position or an import is not checked
// here: its position is its evidence (resolveSlotIdentity).
func checkFreshStartSlot(ctx context.Context, pool *pgxpool.Pool, c CDCConfig, server internal.ServerInfo) (internal.SlotState, error) {
	if c.Import != nil || hasSavedPosition(c) {
		return internal.SlotState{}, nil
	}
	return checkSlotOwnership(ctx, pool, c, server)
}

// checkSlotOwnership is the fresh-start check (no saved position, no import):
// it reports whether the slot exists, and refuses one that this connector
// cannot prove it created, unless AllowSlotTakeover.
//
// Invariant 3 (#557): a slot of the same name may be another source's. Taking
// it over consumes that source's changes, and a later delete of this source
// would drop it.
func checkSlotOwnership(ctx context.Context, pool *pgxpool.Pool, c CDCConfig, server internal.ServerInfo) (internal.SlotState, error) {
	// The confirmed_flush_lsn read here, before the owner check, is the limit
	// the accepted slot is held to (checkSlotOwnerAndIdentity).
	st, err := readSlotOnceFree(ctx, pool, c.SlotName)
	if err != nil {
		return internal.SlotState{}, err
	}
	// Invariant 3 (#558 review): an earlier run of this connector streamed
	// from a slot that is gone, and acked nothing (or it would have a
	// position). Creating a slot now starts at today's WAL: every change it
	// read but did not deliver, and every change made while no slot existed,
	// would be skipped. A snapshot would not bring back the deletes.
	// guard: logrepl-start-position-lost-refused tests=^TestStartPositionLost_SlotDroppedBeforeFirstAck_Refused$|^TestStartPositionLost_SnapshotMode_Refused$ pkgs=./
	if !st.Exists && c.NotFirstStart {
		return st, newStartPositionLostError(c)
	}
	if !st.Exists {
		return st, nil
	}
	if st.Elsewhere {
		return st, newSlotOwnedElsewhereError(c, "it is not a logical replication slot of this database (slot names are "+
			"shared by every database of the server)")
	}
	if holder := st.Holder; holder != nil {
		// Streaming cannot start on a held slot, whatever the settings say.
		return st, newSlotOwnedElsewhereError(c, fmt.Sprintf("another connection streams from it (backend pid %d, "+
			"application_name %q), so it is in use by another source or client", holder.PID, holder.AppName))
	}

	mine := internal.OwnerTag(c.OwnerID, c.SlotName)
	var owner, reason string
	switch {
	case !server.BeaconsSupported():
		reason = "this server (Postgres 13, or a standby) cannot carry the owner marks that would prove which source created it"
	case mine == "":
		reason = "the host that runs this connector passed no connector ID to prove it by (Conduit passes one to every connector it runs)"
	default:
		timeout := c.IdentityCheckTimeout
		if timeout <= 0 {
			timeout = defaultIdentityCheckTimeout
		}
		pctx, cancel := context.WithTimeout(ctx, timeout)
		owner, err = internal.FindSlotOwner(pctx, pool, c.SlotName, c.PublicationName)
		cancel()
		switch {
		case errors.Is(err, internal.ErrSlotActive):
			return st, newSlotOwnedElsewhereError(c, "another connection started streaming from it during the check")
		case err != nil && ctx.Err() != nil:
			return st, err // stopped, not a verdict
		case err != nil:
			// Fail closed with a code (review R3 on #558): the check did not
			// run, so the slot may be another source's.
			return st, newSlotOwnerCheckFailedError(c.SlotName, timeout, err)
		case owner == mine:
			sdk.Logger(ctx).Info().Str("slot", c.SlotName).
				Msg("the replication slot exists and was created by this connector (an earlier start that saved no position); using it")
			return st, nil
		case owner != "":
			reason = fmt.Sprintf("its last owner mark is another Conduit source's (owner tag %s)", shortTag(owner))
		default:
			reason = "it holds no owner mark: it was created by another client, by hand, or by a connector " +
				"version before v0.28.5 that has not run since"
		}
	}

	// guard: logrepl-fresh-start-slot-not-owned-refused tests=^TestSlotOwner_TwoSourcesDefaultSlot_SecondRefused$|^TestSlotOwner_ForeignInactiveSlot_RefusedThenTakenOver$ pkgs=./
	if !c.AllowSlotTakeover {
		return st, newSlotOwnedElsewhereError(c, reason)
	}
	sdk.Logger(ctx).Warn().
		Str("code", string(CodeSlotTakeoverAccepted)).
		Str("slot", c.SlotName).
		Msg(freshStartTakeoverWarning(c.SlotName, reason))
	return st, nil
}

// slotTakeoverLossNote is what a takeover can cost this source itself (review
// L1 on #558): a fresh start whose own slot was replaced finds a slot with no
// owner mark of its own, and taking it over adopts the replacement.
const slotTakeoverLossNote = "Taking a slot over can also lose changes this source has not read yet: if this source ran " +
	"before on a slot of this name and that slot was dropped and created again, the takeover adopts the new slot, and " +
	"the changes the old one held that were never delivered are lost. Set logrepl.allowSlotTakeover only when you accept that"

// freshStartTakeoverWarning is the SLOT TAKEOVER ACCEPTED warning of a fresh
// start that takes over a slot it cannot prove it created.
func freshStartTakeoverWarning(slot, reason string) string {
	return fmt.Sprintf("SLOT TAKEOVER ACCEPTED (logrepl.allowSlotTakeover): replication slot %q exists and this connector "+
		"cannot prove it created it (%s). This source now consumes it from its confirmed_flush_lsn: if another source or "+
		"client uses it, that one loses the changes this source consumes, and its own restart is refused. %s",
		slot, reason, slotTakeoverLossNote)
}

// readSlotOnceFree reads whether the slot exists and who holds it, waiting up
// to slotInUseWait for a holder to let go: the walsender of an earlier start
// of this source can still be on its way out.
func readSlotOnceFree(ctx context.Context, pool *pgxpool.Pool, slot string) (internal.SlotState, error) {
	deadline := time.Now().Add(slotInUseWait)
	for {
		st, err := internal.ReadSlotHolder(ctx, pool, slot)
		if err != nil || st.Holder == nil || st.Elsewhere || time.Now().After(deadline) {
			return st, err
		}
		select {
		case <-ctx.Done():
			return st, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func newSlotOwnedElsewhereError(c CDCConfig, reason string) *SlotError {
	return &SlotError{
		Code: CodeSlotOwnedElsewhere,
		Path: slotNamePath,
		Message: fmt.Sprintf("replication slot %q already exists and this source has no saved position, so it would take the "+
			"slot over, but it cannot prove it created the slot: %s. Two sources that use the same slot consume each other's "+
			"changes, and deleting either one drops the slot the other depends on. The default slot name %q is the usual "+
			"cause: a second source on the same database with the default logrepl.slotName", c.SlotName, reason, "conduitslot"),
		Fix: fmt.Sprintf("Give this source a slot of its own: set `logrepl.slotName` to a name no other source or client uses "+
			"(lower-case letters, digits and underscores), and `%s` to a publication name of its own, then start it again. "+
			"If the slot is left over and nothing uses it any more, drop it (SELECT pg_drop_replication_slot('%s')) and start "+
			"again. Only if you are certain this source should take over the slot and nothing else uses it, start once "+
			"with `logrepl.allowSlotTakeover: true` and remove the setting afterwards. %s. %s", publicationNamePath, c.SlotName,
			slotTakeoverLossNote, firstStartRefusalNote),
	}
}

func newStartPositionLostError(c CDCConfig) *SlotError {
	return &SlotError{
		Code: CodeStartPositionLost,
		Path: slotNamePath,
		Message: fmt.Sprintf("this source has no saved position and this is not its first start (Conduit announces a "+
			"connector's first start once, before it opens), and replication slot %q does not exist. An earlier run "+
			"created the slot and stopped before any record was acknowledged, and the slot was dropped since, or the slot "+
			"name was changed. A new slot starts at the current end of the WAL, so every change since the first start "+
			"that was not delivered would be skipped, and a snapshot would not bring back rows deleted in the meantime. "+
			"This is also the result of a first start that failed before it created the slot (for example refused "+
			"with postgres.source.publication_mismatch, or a connection or permission error): then nothing was "+
			"lost, but the source cannot tell the two cases apart", c.SlotName),
		Fix: "If logrepl.slotName was changed, set it back. Otherwise recreate the source connector, which starts it as " +
			"new (a snapshot with snapshotMode: initial, the default); for a pipeline from a configuration file, give " +
			"the source connector a new id. If the connector's first start failed, nothing was lost. If an earlier " +
			"run streamed from the slot (it was dropped since), changes since the first start may be missing at the " +
			"destination",
	}
}

// newSlotDroppedDuringStartError is CodeStartPositionLost for a start with no
// saved position that found its slot and accepted it, after which the slot
// was dropped before the subscription opened it (review N1 on #558).
func newSlotDroppedDuringStartError(c CDCConfig) *SlotError {
	return &SlotError{
		Code: CodeStartPositionLost,
		Path: slotNamePath,
		Message: fmt.Sprintf("replication slot %q existed when this start checked it and was dropped before the start "+
			"opened it. The source has no saved position, so the slot was its only record of where to read from: a new "+
			"slot would start at the current end of the WAL and skip every change the dropped slot held that was not "+
			"delivered, and every change made while no slot existed. A snapshot would not bring back rows deleted in "+
			"the meantime", c.SlotName),
		Fix: "Find out what dropped the slot (an operator, a cleanup script, another connector's delete) and stop it. " +
			"Then recreate the source connector, which starts it as new (a snapshot with snapshotMode: initial, the " +
			"default), and accept that changes the dropped slot held may be missing at the destination; for a " +
			"pipeline from a configuration file, give the source connector a new id",
	}
}

// CleanupConfig is what a deleted source's cleanup needs.
type CleanupConfig struct {
	URL             string
	SlotName        string
	PublicationName string
	// OwnerID is the deleted connector's Conduit connector ID: the slot and
	// the publication are dropped only if they carry its owner tag.
	OwnerID string
}

// Cleanup drops the replication slot and the publication of a deleted source,
// each only with proof that the source created it (#557):
//
//   - The slot is dropped only if the last owner mark it decodes is this
//     connector's. A slot that is still streamed from after a short wait is
//     kept: Cleanup never terminates another backend.
//   - The publication is dropped only if its comment carries this
//     connector's owner tag and no logical slot of the database remains,
//     since any remaining slot may stream from it.
//
// Whatever is kept is logged as a warning with CodeCleanupSlotKept or
// CodeCleanupPublicationKept, the reason, and the statement that drops it by
// hand. Only a failure to do what it decided to do is returned as an error.
func Cleanup(ctx context.Context, c CleanupConfig) error {
	pool, err := cpool.New(ctx, c.URL)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer pool.Close()

	var errs []error
	if c.SlotName != "" {
		if err := dropSlotIfOwned(ctx, pool, c); err != nil {
			errs = append(errs, err)
		}
	} else {
		sdk.Logger(ctx).Warn().Msg("cleanup: skipping replication slot cleanup, name is empty")
	}
	if c.PublicationName != "" {
		if err := dropPublicationIfOwned(ctx, pool, c); err != nil {
			errs = append(errs, err)
		}
	} else {
		sdk.Logger(ctx).Warn().Msg("cleanup: skipping publication cleanup, name is empty")
	}
	return errors.Join(errs...)
}

func dropSlotIfOwned(ctx context.Context, pool *pgxpool.Pool, c CleanupConfig) error {
	st, err := internal.ReadSlotHolder(ctx, pool, c.SlotName)
	if err != nil {
		return fmt.Errorf("failed to clean up replication slot %q: %w", c.SlotName, err)
	}
	if !st.Exists {
		return nil
	}
	if st.Elsewhere {
		keepSlot(ctx, c, "it is not a logical replication slot of this database")
		return nil
	}
	if st.Holder != nil {
		// A walsender that is going away (this source's, just stopped)
		// releases the slot in a moment, and an active slot cannot be peeked
		// or dropped. Nothing is terminated: the holder may be another
		// source that streams from it.
		var waitErr error
		// guard: logrepl-cleanup-waits-for-inactive-slot tests=^Test_Cleanup_WaitsForOwnHolderToRelease$
		func() { waitErr = waitSlotReleased(ctx, pool, c.SlotName, slotInactiveTimeout) }()
		if waitErr != nil {
			keepSlot(ctx, c, fmt.Sprintf("another connection still streams from it (%v); it is not terminated, since it "+
				"may be another source's", waitErr))
			return nil
		}
	}

	server, err := internal.ReadServerInfo(ctx, pool)
	if err != nil {
		return fmt.Errorf("failed to clean up replication slot %q: %w", c.SlotName, err)
	}
	if !server.BeaconsSupported() {
		keepSlot(ctx, c, "this server (Postgres 13, or a standby) cannot carry the owner marks that prove which source created it")
		return nil
	}
	mine := internal.OwnerTag(c.OwnerID, c.SlotName)
	var owner string
	if mine != "" {
		pctx, cancel := context.WithTimeout(ctx, cleanupOwnerTimeout)
		owner, err = internal.FindSlotOwner(pctx, pool, c.SlotName, c.PublicationName)
		cancel()
		if err != nil {
			keepSlot(ctx, c, fmt.Sprintf("its owner could not be read: %v", err))
			return nil
		}
	}

	// Invariant 3 (#557): only the source that last used the slot may drop
	// it. Another source on the same slot name would lose its slot and every
	// change it had not delivered yet. Without a connector ID there is no
	// tag to prove it by: mine and an unmarked slot's owner are both "", so
	// the mine == "" half is what keeps a hand-made or pre-v0.28.5 slot then.
	// One decision, one guard (review F2 on #558).
	// guard: logrepl-cleanup-slot-not-owned-kept tests=^TestSlotOwner_DeleteSecondSource_KeepsFirstSlot$|^Test_Cleanup_ForeignSlot_Kept$|^Test_Cleanup_NoConnectorID_UnmarkedSlot_Kept$ pkgs=./
	if mine == "" || owner != mine {
		reason := "it holds no owner mark of this connector: it was created by another source or client, or last used " +
			"by a connector version before v0.28.5"
		switch {
		case mine == "":
			reason = "this connector has no Conduit connector ID to prove it by"
		case owner != "":
			reason = fmt.Sprintf("its last owner mark is another Conduit source's (owner tag %s)", shortTag(owner))
		}
		keepSlot(ctx, c, reason)
		return nil
	}
	if _, err := pool.Exec(ctx, "SELECT pg_drop_replication_slot($1)", c.SlotName); err != nil {
		// An active slot cannot be dropped: whoever started streaming from
		// it since the check keeps it.
		return fmt.Errorf("failed to clean up replication slot %q: %w", c.SlotName, err)
	}
	sdk.Logger(ctx).Info().Str("slot", c.SlotName).Msg("cleanup: dropped the replication slot this connector created")
	return nil
}

func keepSlot(ctx context.Context, c CleanupConfig, reason string) {
	sdk.Logger(ctx).Warn().
		Str("code", string(CodeCleanupSlotKept)).
		Str("slot", c.SlotName).
		Msgf("cleanup: replication slot %q is kept: %s. A slot nobody streams from retains WAL on the server. If no "+
			"source or client uses it, drop it by hand: SELECT pg_drop_replication_slot('%s')", c.SlotName, reason, c.SlotName)
}

func dropPublicationIfOwned(ctx context.Context, pool *pgxpool.Pool, c CleanupConfig) error {
	tag, exists, err := internal.PublicationOwner(ctx, pool, c.PublicationName)
	if err != nil {
		return fmt.Errorf("failed to clean up publication %q: %w", c.PublicationName, err)
	}
	if !exists {
		return nil
	}
	mine := internal.PublicationOwnerTag(c.OwnerID, c.PublicationName)
	// Invariant 3 (#557): a publication this connector did not create may be
	// another source's or the user's.
	// guard: logrepl-cleanup-publication-not-owned-kept tests=^Test_Cleanup_ForeignPublication_Kept$
	if mine == "" || tag != mine {
		keepPublication(ctx, c, "this connector did not create it (its comment carries no owner tag of this connector)")
		return nil
	}
	slots, err := internal.LogicalSlots(ctx, pool)
	if err != nil {
		return fmt.Errorf("failed to clean up publication %q: %w", c.PublicationName, err)
	}
	// Invariant 3 (#557): a slot that streams from a dropped publication
	// stops, and on restart decodes nothing of the changes made while the
	// publication was gone. Publications are not tied to slots, so any
	// remaining logical slot of the database may use it.
	// guard: logrepl-cleanup-publication-in-use-kept tests=^Test_Cleanup_PublicationWithOtherSlot_Kept$
	if len(slots) > 0 {
		keepPublication(ctx, c, fmt.Sprintf("logical replication slots %v remain in this database, and any of them may stream from it", slots))
		return nil
	}
	if err := internal.DropPublication(ctx, pool, c.PublicationName, internal.DropPublicationOptions{IfExists: true}); err != nil {
		return fmt.Errorf("failed to clean up publication %q: %w", c.PublicationName, err)
	}
	return nil
}

func keepPublication(ctx context.Context, c CleanupConfig, reason string) {
	sdk.Logger(ctx).Warn().
		Str("code", string(CodeCleanupPublicationKept)).
		Str("publication", c.PublicationName).
		Msgf("cleanup: publication %q is kept: %s. If nothing uses it, drop it by hand: DROP PUBLICATION \"%s\"",
			c.PublicationName, reason, c.PublicationName)
}

// shortTag is what messages show of an owner tag.
func shortTag(tag string) string {
	if len(tag) > 8 {
		return tag[:8]
	}
	return tag
}

// firstStartRefusalNote ends the fix of a refusal that can stop a source's
// first start before its slot exists (review N2 on #558). Conduit announces
// the first start (LifecycleOnCreated) once, before an Open that may then
// fail: the next start is not announced, finds no slot, and is refused with
// CodeStartPositionLost although nothing was lost.
const firstStartRefusalNote = "If this was the source connector's first start, recreate the connector after the fix " +
	"instead of starting it again: a source that never saved a position and has no slot is refused on every later " +
	"start (postgres.source.start_position_lost), since it cannot tell a failed first start from a lost slot"
