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

//go:build conduitchaos

package chaos

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	postgres "github.com/conduitio/conduit-connector-postgres"
	"github.com/conduitio/conduit-connector-postgres/internal/chaospoint"
	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/snapshot"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// runRealChild is the actual chaos child: a real *postgres.Source
// (github.com/conduitio/conduit-connector-postgres, this repo's own root
// package), constructed and driven exactly the way
// source_integration_test.go's TestSource_Open/TestSource_Read already
// prove works outside sdk.Serve - sdk.Util.ParseConfig, then Open, then a
// ReadN(ctx, 1) loop - extended (for the first time in this repo, outside a
// real `conduit run`) to also call Ack and Teardown. It never returns:
// every exit path is an explicit os.Exit.
//
// Contract with the parent (harness plan §3):
//  1. durable before ack: every record is appended (and fsynced - see
//     Ledger.AppendSync) to the shared ledger strictly before this child
//     acks it upstream via Source.Ack.
//  2. single-writer ack loop: one goroutine, reading and acking one record
//     at a time, so "N ACKED lines observed" is an unambiguous progress
//     signal for the parent.
//  3. markers on stdout as single, unbuffered-in-practice writes (fmt.Printf
//     builds the whole line before issuing one Write) - logs never go to
//     stdout, only to stderr, so the parent's marker-line scanner never has
//     to filter noise.
func runRealChild() {
	ctx := context.Background()

	total, err := strconv.ParseUint(os.Getenv(envTotal), 10, 64)
	if err != nil {
		childFatalf("bad %s=%q: %v", envTotal, os.Getenv(envTotal), err)
	}
	batchSize, err := strconv.Atoi(os.Getenv(envBatchSize))
	if err != nil {
		childFatalf("bad %s=%q: %v", envBatchSize, os.Getenv(envBatchSize), err)
	}
	run, err := strconv.Atoi(os.Getenv(envRun))
	if err != nil {
		childFatalf("bad %s=%q: %v", envRun, os.Getenv(envRun), err)
	}

	table := requireEnv(envTable)
	url := requireEnv(envURL)
	slot := requireEnv(envSlot)
	pub := requireEnv(envPub)
	ledgerPath := requireEnv(envLedger)
	haltExpected := os.Getenv(envHaltExpected) == envValueTrue

	// Resume protocol: the ledger's last entry is the model of the engine's
	// last durable checkpoint (every entry is fsynced before its ack), so a
	// restart opens the source AT that entry's raw position — the same
	// position bytes the engine would have persisted. This is what makes
	// every B1 restart scenario (approve, re-detect, wedge regression) run
	// the connector's real resume path.
	entries, _, err := ReadLedger(ledgerPath)
	if err != nil && !os.IsNotExist(err) {
		childFatalf("read ledger: %v", err)
	}
	var resumePosition opencdc.Position
	if len(entries) > 0 {
		raw, err := base64.StdEncoding.DecodeString(entries[len(entries)-1].RawPosition)
		if err != nil {
			childFatalf("decode last ledger position: %v", err)
		}
		resumePosition = opencdc.Position(raw)
		printMarkerf("RESUME %d", len(entries))
	}

	ledger, err := OpenLedger(ledgerPath)
	if err != nil {
		childFatalf("open ledger: %v", err)
	}

	src := postgres.NewSource()
	cfg := config.Config{
		"url":                     url,
		"tables":                  table,
		"snapshotMode":            "initial",
		"cdcMode":                 "logrepl",
		"logrepl.slotName":        slot,
		"logrepl.publicationName": pub,
		"logrepl.autoCleanup":     "false", // this harness owns slot/publication cleanup (reaper.go)
		// The connector's own avro encoding (independent of, and not what
		// F-1 flagged - see doc.go) chokes on a NULL value in a non-nullable
		// numeric Avro field, which the seeded test table
		// (test.SetupTestTableWithName) deliberately includes to exercise
		// elsewhere. Avro schema attachment isn't what this scenario is
		// proving; disabling it keeps the smoke test focused on Ack/batch/
		// handoff instead of an unrelated pre-existing encoding edge case.
		//
		// TODO(#326): this is broader than "a NULL numeric column" - Avro
		// schema extraction (source/schema/avro.go) emits a non-nullable
		// field type for ANY nullable Postgres column of any type it maps
		// at all, not just bytes-backed logical types: neither
		// pgconn.FieldDescription nor pglogrepl.RelationMessageColumn - the
		// extractor's only inputs - carry a nullability flag, so it
		// structurally cannot emit a union today for anything. Deleting the
		// seeded NULL-numeric row and rerunning still fails, on a plain
		// nullable int column, which is what proves this. WithAvroSchema
		// defaults to true (source/config.go), so this is the connector's
		// shipped default failing against its own standard test table.
		// B0-3/B0-4 must make an explicit decision about whether to keep
		// withAvroSchema=false here or fix #326 first, rather than silently
		// inheriting this workaround - DBZ-3 Area 2 is specifically about
		// schema behaviour across a restart, and proving crash-safety with
		// schema attachment off is a narrower claim than it reads as.
		"logrepl.withAvroSchema": "false",
		"sdk.batch.size":         strconv.Itoa(batchSize),
	}

	if imp := os.Getenv(envImport); imp != "" {
		cfg["snapshotMode"] = "never"
		cfg["logrepl.import.debeziumOffset"] = imp
		// #501: the harness's offsets are written by the harness, not by a
		// Debezium that could have skipped records.
		cfg["logrepl.import.debeziumOffset.confirmNoSkippedRecords"] = strconv.FormatBool(true)
	}
	if batchSize > 0 {
		// Required whenever sdk.batch.size > 0 - see
		// SourceWithBatch's own warning in conduit-connector-sdk - and
		// exercises exactly the read-ahead goroutine finding F-1 flagged
		// as unverified outside sdk.Serve.
		cfg["sdk.batch.delay"] = "20ms"
		// The snapshot page size is snapshot.fetchSize, not sdk.batch.size.
		// Forward the small chaos batch so a snapshot still spans several
		// pages and a kill lands between them.
		cfg["snapshot.fetchSize"] = strconv.Itoa(batchSize)
	}

	// Conduit runs a connector under a stable connector ID, and the source
	// proves by it that a slot it finds on a start with no saved position
	// is its own (#557): a kill before the first ack restarts with no
	// position on the slot this child created. Every run of one scenario is
	// the same connector, so the ID is derived from the slot.
	ctx = test.WithConnectorID(ctx, "chaos:"+slot)

	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), postgres.Connector.NewSpecification().SourceParams); err != nil {
		childFatalf("parse config: %v", err)
	}

	if err := openAsConduit(ctx, src, cfg, run, resumePosition); err != nil {
		childFatalf("%v", err)
	}
	printMarkerf("OPENED")

	var acked uint64
	var lastAcked opencdc.Position
	for acked < total {
		recs, err := src.ReadN(ctx, 1)
		if err != nil {
			// The B1 halt (D5) is a terminal, coded error: when this run
			// expects it (envHaltExpected), report it and exit 0 so the
			// parent can assert on the message; when it is NOT expected, a
			// halt error is exactly as fatal as any other read failure.
			if handleDriftHalt(ctx, src, err, haltExpected) {
				return // unreachable: handleDriftHalt exits 0
			}
			childFatalf("readn (after %d acked): %v", acked, err)
		}

		for _, rec := range recs {
			appendAndAck(ctx, src, ledger, run, table, rec)
			lastAcked = rec.Position

			acked++
			printMarkerf("ACKED %d", acked)

			if acked >= total {
				break
			}
		}
	}

	printMarkerf("DONE")

	settleSlot(ctx, url, slot, lastAcked)

	if err := src.Teardown(ctx); err != nil {
		childFatalf("teardown: %v", err)
	}
	if err := ledger.Close(); err != nil {
		childFatalf("close ledger: %v", err)
	}

	os.Exit(0)
}

// settleSlot waits, when envSettleSlot asks for it, until the slot's
// confirmed_flush_lsn is past the commit of the last acked record. It fails
// the child after 90s.
func settleSlot(ctx context.Context, url, slot string, lastAcked opencdc.Position) {
	if os.Getenv(envSettleSlot) != envValueTrue {
		return
	}
	p, err := position.ParseSDKPosition(lastAcked)
	if err != nil {
		childFatalf("settle: parse last acked position: %v", err)
	}
	commit, err := p.TxCommit()
	if err != nil || commit == 0 {
		childFatalf("settle: last acked position has no commit LSN (%v)", err) // not the position: it holds the slot identity key
	}
	pool, err := cpool.New(ctx, url)
	if err != nil {
		childFatalf("settle: connect: %v", err)
	}
	defer pool.Close()
	for deadline := time.Now().Add(90 * time.Second); ; {
		var past bool
		err := pool.QueryRow(ctx,
			"SELECT confirmed_flush_lsn > $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1", slot, commit.String()).Scan(&past)
		if err == nil && past {
			printMarkerf("SETTLED")
			return
		}
		if time.Now().After(deadline) {
			childFatalf("settle: slot %s not past %s after 90s (err %v)", slot, commit, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// handleDriftHalt reports whether err is the D5 schema-drift halt and, when
// it is (and this run expects it, per envHaltExpected), handles it as the
// child's expected terminal: the halt message goes to stderr (HALT_MSG, for
// the parent's assertions), the HALTED marker to stdout, then Teardown before
// exit 0. Teardown matters, exactly like the engine when a pipeline stops on
// a terminal error: the connector's subscription stop sends a final standby
// status update (subscription.sentStandbyDone), which is what makes the
// marker's acked position visible to the server as confirmed_flush_lsn
// (FM10). Exiting without it would race the 1s standby tick and leave the
// slot's flush position arbitrarily stale — a harness artifact, not engine
// behavior. Returns false when err is not the halt error, so the caller
// keeps treating it as fatal.
func handleDriftHalt(ctx context.Context, src sdk.Source, err error, haltExpected bool) bool {
	if !haltExpected || !strings.Contains(err.Error(), logrepl.ErrorCodeSchemaDriftHalt) {
		return false
	}
	fmt.Fprintf(os.Stderr, "HALT_MSG: %s\n", err.Error())
	printMarkerf("HALTED")
	if err := src.Teardown(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "HALT_TEARDOWN_ERR: %v\n", err)
	}
	os.Exit(0)
	return true
}

// appendAndAck models the engine's durable-before-ack step for one record:
// build the ledger entry, park at the FM2 kill window when it is the drift
// marker (delivered but not yet durable — a kill here must NOT read as an
// approval), fsync the entry (invariant 1 / F-6), park at the FM1 kill
// window when it is the marker (durable but not yet acked — a kill here IS
// the approval), then ack. Failures are fatal via childFatalf, with the
// exact messages the inline loop used.
// openAsConduit opens the source as Conduit does: it announces the
// connector's first start once (LifecycleOnCreated) before it opens it. A
// later start with no position is a restart before the first ack, which is
// refused if the slot is gone (#558).
func openAsConduit(ctx context.Context, src sdk.Source, cfg config.Config, run int, pos opencdc.Position) error {
	if run == 1 {
		if err := src.LifecycleOnCreated(ctx, cfg); err != nil {
			return fmt.Errorf("lifecycle on created: %w", err)
		}
	}
	if err := src.Open(ctx, pos); err != nil {
		return fmt.Errorf("open: %w", err)
	}
	return nil
}

func appendAndAck(ctx context.Context, src sdk.Source, ledger *Ledger, run int, table string, rec opencdc.Record) {
	entry, err := buildLedgerEntry(run, table, rec)
	if err != nil {
		childFatalf("build ledger entry: %v", err)
	}

	// Every record: delivered, not yet durable, not acked. Parking the Nth
	// reach holds that record in flight while the connector keeps running
	// (the B2 flush-gate kill window).
	chaospoint.Reach(chaospoint.RecordSeen)

	// The FM2 kill window (design doc): the drift marker has been
	// delivered by the connector (it is in the iterator's channel) but is
	// not yet durable. Parking here proves a kill whose restart must NOT
	// see an approval: it resumes below the marker and halts again via
	// driftAcrossRestart.
	if entry.Drift {
		chaospoint.Reach(chaospoint.DriftMarkerSeen)
	}

	// Invariant 1 / F-6 model (Ledger.AppendSync's doc comment):
	// durable-before-ack. This append (and its fsync, inside AppendSync)
	// MUST complete before Ack is called below.
	if _, err := ledger.AppendSync(entry); err != nil {
		childFatalf("ledger append: %v", err)
	}

	if entry.Drift {
		// The FM1 kill window (design doc): the marker is durable
		// (fsynced) but not yet acked. Parking here proves a kill whose
		// restart IS the approval — it resumes from the marker's position
		// and never halts again. The marker's durability is asserted to be
		// observable (the drift entry exists in the ledger), not prevented.
		chaospoint.Reach(chaospoint.DriftMarkerAppended)
		printMarkerf("DRIFT_PERSISTED")
	}

	if err := src.Ack(ctx, rec.Position); err != nil {
		childFatalf("ack: %v", err)
	}

	if entry.Drift {
		// The #338 kill window: the marker is durable AND acked, the halt is
		// armed but not yet surfaced, and no teardown has run. The restart
		// after a kill here is the approval, and must deliver the row that
		// decided the drift.
		chaospoint.Reach(chaospoint.DriftMarkerAcked)
	}
}

// ledgerOpCDC is LedgerEntry.Op for a CDC delivery.
const ledgerOpCDC = "cdc"

// buildLedgerEntry decodes rec's position to classify it as a snapshot or
// CDC delivery and derive a DeliveryKey. It deliberately reads the DECODED
// position - never rec.Key or rec.Metadata's collection name - for the
// delivery identity: a snapshot delivery's key is its cursor's LastRead
// (the row-ordinal the snapshot iterator itself is authoritative about) and
// a CDC delivery's key is its LSN, both of which come from the exact same
// position bytes source_integration_test.go and every production position
// round-trip already rely on, so the ledger analyzer never needs its own
// understanding of table schema.
func buildLedgerEntry(run int, table string, rec opencdc.Record) (LedgerEntry, error) {
	pos, err := position.ParseSDKPosition(rec.Position)
	if err != nil {
		return LedgerEntry{}, fmt.Errorf("parse position: %w", err)
	}

	entry := LedgerEntry{
		Run:         run,
		Table:       table,
		RawPosition: base64.StdEncoding.EncodeToString(rec.Position),
		Resumed:     rec.Metadata[snapshot.MetadataSnapshotResumed] == "true",
		Drift:       rec.Metadata[logrepl.MetadataSchemaDrift] == "true",
	}
	// rec.Key, not the decoded position's snapshot/CDC identity: this is the
	// ROW's own business key (the connector's default "id" column), captured
	// so a scenario can assert the exact set of rows delivered - see
	// LedgerEntry.Key's doc comment for why that is a different property
	// than DeliveryKey proves. Both the snapshot and CDC iterators always
	// set rec.Key (source/snapshot/fetch_worker.go, source/logrepl), but
	// guard the nil case anyway rather than let a future connector change
	// that stops doing so panic here instead of failing the test loudly.
	if rec.Key != nil {
		entry.Key = string(rec.Key.Bytes())
	}

	switch pos.Type {
	case position.TypeSnapshot:
		entry.Op = "snapshot" //nolint:goconst // the literal is a wire value shared with test assertions; a constant here would not make the call sites clearer
		if cp, composite := pos.CompositeSnapshots[table]; composite {
			// A composite table's progress is its key tuple, in key order.
			entry.DeliveryKey = fmt.Sprintf("snapshot:%v", cp.LastRead)
			break
		}
		sp, ok := pos.Snapshots[table]
		if !ok {
			return LedgerEntry{}, fmt.Errorf("snapshot position has no entry for table %q: %+v", table, pos.Snapshots)
		}
		entry.DeliveryKey = fmt.Sprintf("snapshot:%d", sp.LastRead)
		if sp.LowPassLastRead != nil {
			// The low pass of a legacy entry keeps LastRead and moves
			// LowPassLastRead (source/snapshot.FetchWorker), so its rows
			// are told apart by that field.
			entry.DeliveryKey = fmt.Sprintf("snapshot-low:%d", *sp.LowPassLastRead)
		}
	case position.TypeCDC:
		entry.Op = ledgerOpCDC
		entry.DeliveryKey = fmt.Sprintf("cdc:%s", pos.LastLSN)
		if pos.TxCommitLSN != "" && pos.TxSeq != 0 {
			// The change key, not the LSN: rows of one multi-row insert
			// (COPY) share an LSN, so an LSN identity would report distinct
			// rows as duplicates (#331).
			entry.DeliveryKey = fmt.Sprintf("cdc:%s/%d", pos.TxCommitLSN, pos.TxSeq)
		}
		if entry.Drift {
			// A drift marker's position carries the key one below the
			// change that decided the drift (#338), which is the key of the
			// record delivered just before it. It is not a delivery of that
			// change, so give it its own identity: otherwise the ledger
			// reports it as a duplicate of the previous record.
			entry.DeliveryKey = "drift:" + entry.DeliveryKey
		}
	default:
		// Not the raw position: it holds the slot identity key (#442).
		return LedgerEntry{}, fmt.Errorf("unexpected position type %q (%d-byte position)", pos.Type, len(rec.Position))
	}

	return entry, nil
}

// runEchoChild is a trivial, Postgres-free child mode used only by
// harness_test.go to prove the spawn/wait/marker/sigkill plumbing itself
// (harness.go) independently of whether the real Postgres-backed child
// works - so a harness bug and a connector bug never masquerade as each
// other. It calls chaospoint.Reach envEchoReaches times (default 5),
// printing a REACHED marker after each non-parking reach; if PGCHAOS_PARK
// targets SnapshotFetchRow's Nth reach, chaospoint.Reach itself prints
// PARKED and blocks forever, exactly as it would for the real child (see
// internal/chaospoint).
func runEchoChild() {
	n, err := strconv.Atoi(os.Getenv(envEchoReaches))
	if err != nil || n <= 0 {
		n = 5
	}

	printMarkerf("OPENED")
	for i := 1; i <= n; i++ {
		chaospoint.Reach(chaospoint.SnapshotFetchRow)
		printMarkerf("REACHED %d", i)
	}
	printMarkerf("DONE")

	os.Exit(0)
}

// printMarkerf writes one line to stdout via a single fmt.Printf call
// (fmt.Printf builds the complete formatted string before issuing one
// Write), so the parent's line-scanner (harness.go) never observes a torn
// partial marker.
func printMarkerf(format string, args ...any) {
	fmt.Printf(format+"\n", args...)
}

// childFatalf reports a child-side failure on stderr (never stdout - the
// parent's marker scanner only reads stdout) with a load-bearing prefix
// that makes a broken child unmistakable in CI logs, and exits nonzero.
func childFatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "CHILD_FATAL: "+format+"\n", args...)
	os.Exit(1)
}

// requireEnv reads name or childFatalf's loudly - every string-valued env
// var runRealChild depends on goes through this, so a missing value fails
// immediately with a clear "missing PGCHAOS_X" message instead of flowing
// silently into sdk.Util.ParseConfig/Source.Open as an empty string and
// surfacing later as a confusing, indirect connector error.
func requireEnv(name string) string {
	v := os.Getenv(name)
	if v == "" {
		childFatalf("missing %s", name)
	}
	return v
}
