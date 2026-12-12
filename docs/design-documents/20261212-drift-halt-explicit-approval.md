# Halt on schema drift without a marker, approve by configuration

## Summary

Issue #524. Under `halt` (and `evolve` for a narrowing change) the source
stops with `postgres.schema_drift.halt` before the change that decided the
drift is emitted. It writes no marker record and commits no shape. A restart
halts again. The operator accepts the new shape by listing it in
`logrepl.schemaDrift.approve` as `<schema.table>@<schema hash>`, copied from the
error. This amends D1, D3, D4 and D5 of
`20260829-dbz3-b1-schema-drift-escape-hatch.md`, and leaves
`20261015-drift-marker-source-signal.md` in force for the destination only
(markers written by older versions).

Tier 1: it changes what reaches a destination on a halt and how a halt is
resolved.

## Problem

Measured on Conduit `main` at `36fc854a` (postgres v0.26.0), Postgres 17,
classic engine, default error recovery: `ALTER TABLE orders DROP COLUMN amount`
on a running pipeline to Kafka.

1. The marker (`operation: create`, key `null`, payload `null`, metadata
   `postgres.schema.drift=true`) was written to the Kafka topic between the
   last old-shape row and the first new-shape row. Only this connector's
   destination skips markers; every other destination writes one as data.
   Conduit invariant 6.
2. The pipeline went `Recovering` and was `Running` again about 2 s later.
   Conduit restarts a pipeline whose source failed (a connector error cannot be
   marked fatal), and B1 made any restart the approval (D1: "Restart is the
   operator's acknowledgment"). The dropped column was accepted with no
   operator action: `halt` behaved as `evolve` with an extra record.

## Constraints

- Invariant 6: no change is delivered through a shape the policy did not
  accept, and no record a row did not produce reaches a destination.
- Invariants 1 and 3: the halt must not ack past the deciding change or drop
  it.
- Fail closed: an engine restart cannot be told apart from an operator's, so a
  restart cannot be the approval.
- No position format change. Positions written by older versions (including a
  marker's, with `schema_drift_marker`) stay readable.

## Decision

1. `decideDriftOnDelivery` returns the halt error for an unapproved halting
   drift. `Handle` returns it before the change is emitted, as the TRUNCATE
   refusal does. Nothing at or past the change is acked, so the slot and the
   last position stay before it.
2. The shape is not committed to the live history on a halt. A restart
   re-delivers the change, decides the same drift against the same durable
   shape (`driftAcrossRestart`, or `driftInProcess` when the old shape is
   replayed) and halts again.
3. `logrepl.schemaDrift.approve` lists `<schema.table>@<hash>` entries. A
   halting drift whose new hash is listed for its table is accepted like an
   evolve-compatible change (committed, logged at INFO). An entry names one
   shape, so leaving it set does not approve a later change. A revert of the
   DDL needs no setting: the old shape is not drift.
4. The halt error names the entry to set and the setting, and says that a
   restart without it halts again.
5. The destination keeps skipping proven markers (older sources, in flight
   during an upgrade).

## Alternatives

- **Keep the marker, gate the restart on configuration.** Fixes 2, not 1: the
  marker still reaches every non-Postgres destination.
- **Make the halt fatal in Conduit.** A connector error cannot carry a fatal
  flag over the protocol, and the marker still reaches the destination.
  Needs a protocol change.
- **Drop markers in the engine.** A privileged integration for one connector;
  rejected by the project rules.
- **Approve by table name only.** A setting left in place would approve every
  later change of that table.

## Failure modes

| Failure | Behaviour |
| --- | --- |
| Drift, no approval | Halts at the deciding change; nothing emitted; every restart halts again (`Recovering` loop with backoff). |
| Drift, approved hash | Delivered through the new shape; history records it. |
| Approval for another hash | Halts. |
| DDL reverted | Old shape is not drift; resumes. |
| Second DDL before approval | The first delivered change of the table decides against the durable (old) shape; the error names the shape it sees. |
| Crash during the halt | Nothing was committed; the restart halts again. |
| Upgrade while an old-version marker is acked | The marker's history already holds the new shape (the old version approved it); resumes. |
| Old-version marker reaching this destination | Skipped as before (20261015 design). |
| Invalid approval entry | Refused at validation with `postgres.schema_drift.approve_invalid`. |

## Upgrade and rollback

No position change. Rolling back to a version that emits markers restores the
old behaviour, including the marker and restart-approval.

## Observability

The halt error (code `postgres.schema_drift.halt`) and the `Recovering` status
carry the entry to set. An approved drift logs at INFO with both hashes.

## Related

- #524, ConduitIO/conduit#3785 (finding 2).
