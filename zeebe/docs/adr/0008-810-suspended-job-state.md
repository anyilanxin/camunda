# Suspended job state: withhold jobs of a suspended process instance from hand-out

**DRI**: Ambrose Tan

**Status**: Accepted (8.10)

**Purpose**: Defines the persisted `SUSPENDED` job state — why it exists, what writes and clears it,
and what it does and does not cover.

**Audience**: Zeebe engineers working on job processing, process instance suspension, or the
activatable index, and AI agents reasoning about job state transitions.

## Context

Suspending a process instance does not remove its jobs from the activatable index
(`JOB_ACTIVATABLE_BY_PRIORITY`). A worker can still activate such a job, execute it, and then have
its `CompleteJob` or `FailJob` rejected by the suspension gate. This wastes worker capacity, repeats
external side effects in the job handler, and forms an activate-execute-reject-time-out-retry cycle.

Skipping suspended jobs while collecting an activation batch (the gate used for banned instances)
was measured on a backlog of 1000 suspended jobs of the polled job type:

|               Benchmark                |  backlog 0  | backlog 1000 | retained |
|----------------------------------------|-------------|--------------|----------|
| `measureEmptyActivation` run 1         | 25181 ops/s | 294 ops/s    | 1.2%     |
| `measureEmptyActivation` run 2         | 8575 ops/s  | 325 ops/s    | 3.8%     |
| `measureActivationBehindBacklog` run 1 | 522 ops/s   | 228 ops/s    | 43.7%    |
| `measureActivationBehindBacklog` run 2 | 587 ops/s   | 247 ops/s    | 42.1%    |

That is about 3 microseconds per suspended job, paid on every poll even when the poll returns
nothing, and linear in backlog size. A gate could not be used: it would cost too much for a large
backlog and would run on every poll, whether or not the poll finds work.

## Decision

**D1. `SUSPENDED` is a persisted `JobState.State`, written only by `Job.SUSPENDED` and left only by
`Job.RESUMED` or deletion.** A job in this state is removed from the activatable index, so no scan
visits it and hand-out cost returns to zero.

Transition table:

|           From state            |      Event      |                   Guard                   |                                    Effect                                     |
|---------------------------------|-----------------|-------------------------------------------|-------------------------------------------------------------------------------|
| `ACTIVATABLE`                   | `Job.SUSPENDED` | job is in `ACTIVATABLE`                   | state set to `SUSPENDED`, job removed from activatable index                  |
| `WAITING_FOR_SECRET_RESOLUTION` | `Job.SUSPENDED` | job is in `WAITING_FOR_SECRET_RESOLUTION` | state set to `SUSPENDED`; suspension overrides secret-waiting                 |
| `SUSPENDED`                     | `Job.SUSPENDED` | job is in `SUSPENDED`                     | no-op (idempotent)                                                            |
| other state                     | `Job.SUSPENDED` | job is not suspendable                    | no-op                                                                         |
| `SUSPENDED`                     | `Job.RESUMED`   | job is in `SUSPENDED`                     | state set to `ACTIVATABLE`, job re-inserted by its type, tenant, and priority |
| other state                     | `Job.RESUMED`   | job is not in `SUSPENDED`                 | no-op                                                                         |
| any state                       | job deletion    | —                                         | job record and state removed, same as any other job                           |

Each guard returns silently instead of throwing, because an exception in an event applier bans the
process instance, or fails the partition on replay. The precondition is enforced by the guard, not
documented as a caller obligation.

**D2. Suspend walks the element instance tree; resume seeks the jobs-by-process-instance index
(D5). Both write one job event per affected job.** Both use
`ProcessInstanceSuspensionJobBehavior`; suspend's tree walk follows the same `ArrayDeque` pattern as
migration. Cost is paid once per suspend, and once per resume cycle, not on every poll.

- **Suspend:** append `Job.SUSPENDED` for every `ACTIVATABLE` or `WAITING_FOR_SECRET_RESOLUTION` job,
  then append `ProcessInstance.SUSPENDED`. Job parking finishes before the instance marker is set, in
  one record batch: `Job.SUSPENDED` is a fixed-size event regardless of the job, so the walk's output
  is bounded by the instance's job count alone.
- **Resume:** a `RESUME_JOBS` command seeks `JOBS_BY_PROCESS_INSTANCE` (see D5) from the resume
  cursor and, for every job the seek reaches, appends `Job.RESUMED` and calls
  `BpmnJobActivationBehavior.publishWork` so stream and poll workers see the job again. Unlike
  suspend's fixed-size event, publishing a job a stream is waiting for appends a
  `JobBatch.ACTIVATED` carrying that job's fetched variables, so a resume batch's size depends on the
  jobs it reaches rather than only their count. A cycle takes as many jobs as its record batch has
  room for — sized with `BpmnJobActivationBehavior.maxHandOutLength` and `canWriteEventOfLength`, the
  pair `SecretReferenceBatchReactivateJobsProcessor` uses for the same problem — and appends the next
  `RESUME_JOBS` carrying the cursor for what it does not reach, so an instance whose parked jobs do
  not fit one batch resumes over as many cycles as it needs instead of overflowing a single one.
- **Child instances:** left untouched. `ElementInstanceState.getChildren` does not return a child
  instance root, so the walk never reaches those jobs.
- **Other job states at suspend time:** `ACTIVATED`, `FAILED`, and `ERROR_THROWN` stay as they are
  (already off the activatable index). An `ACTIVATED` job that times out while the instance is still
  `SUSPENDED` is parked by `JobTimeOutProcessor` (see D3) so it does not loop on rejected timeouts;
  that same `Job.SUSPENDED` transition is also what backfills the job into
  `JOBS_BY_PROCESS_INSTANCE` (see D5) if it predates the index and is not already indexed.
- **Secret-waiting:** overridden to `SUSPENDED` so a later secret resolution cannot put the job back
  into the hand-out index while the instance is suspended.

**D3. Most worker lifecycle commands need no new handling; `JobTimeOut` is the exception that parks
an already-activated job.**

Command surface table:

|                           Command                            |                                                                 Behavior while a job is `SUSPENDED` / instance is suspended                                                                  |
|--------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ActivateJobs` (poll or stream)                              | job is absent from the index; not handed out                                                                                                                                                 |
| `CompleteJob`, `FailJob`, `ThrowError`, `UpdateJob`, `Yield` | not reached — the suspension gate on the process instance rejects or buffers the command before it dispatches to a job processor                                                             |
| `JobFail` (immediate retry)                                  | rejected by the gate                                                                                                                                                                         |
| `JobRecurAfterBackoff`                                       | buffered by the gate; `JobRecurAfterBackoffProcessor`'s exhaustive switch gains a `SUSPENDED` branch naming the suspension, unreachable while the marker is present                          |
| `JobTimeOut`                                                 | processed while the instance marker is present (`SuspensionBehavior.PROCESS`); after `TIMED_OUT`, if `getSuspensionState == SUSPENDED`, append `Job.SUSPENDED` instead of notifying hand-out |
| `CancelJob`                                                  | deletes the job, same as any other state                                                                                                                                                     |
| process instance termination                                 | deletes the job, same as any other state                                                                                                                                                     |

Notes:

- `JobTimeOut` checks `getSuspensionState == SUSPENDED`, not `isSuspended`, so a job is not re-parked
  during `RESUMING`. `Job.SUSPENDED` is a follow-up event (same batch, bypasses the gate). Exporters
  still see `TIMED_OUT` only; that matches D4.
- `CANCELABLE_STATES` includes `SUSPENDED` so termination deletes parked jobs.
- The `JobRecurAfterBackoff` `SUSPENDED` switch branch is a safety net only; the gate already blocks
  that processor while suspended.

**D4. `Job.SUSPENDED` and `Job.RESUMED` are exported but not consumed.** Both exporters filter by an
allow-list (`JobHandler.JOB_EVENTS`, `JobExportHandler.EXPORTABLE_INTENTS`) that does not include
these intents, so they reach no secondary storage. Suspension of a job stays visible at process
instance level only.

**D5. `JOBS_BY_PROCESS_INSTANCE` is a key-only secondary index of every job by its process
instance, closing the resume re-walk that D2's chunking reduced but did not eliminate.** A new
column family (`ZbColumnFamilies`, value 162, `PARTITION_LOCAL`), keyed
`[processInstanceKey | jobKey] -> DbNil`, lets resume seek a process instance's jobs directly
instead of walking the element instance tree once per `RESUME_JOBS` cycle. This is unrelated to the
rejected "Parked column family (eager)" alternative below: that alternative would have moved the
job *record* itself into another column family, creating a second place to keep a record
consistent; this index stores only the key, alongside the existing `State` enum — the same shape as
`JOB_ACTIVATABLE_BY_PRIORITY` and `JOBS_BY_SECRET_REFERENCE`.

- **Scope.** The index covers every job on the process instance, not only suspended ones — broader
  than suspend/resume alone needs, because it is a generic, reusable secondary index. It is kept in
  sync at the two existing chokepoints in `DbJobState`: `createJobRecord` upserts an entry on every
  job creation, including the deprecated legacy `create()` path, so replaying an old log through
  that path still populates the index for jobs that predate it; `delete()` removes the entry
  (`deleteIfExists`), covering completion, cancellation, and error-thrown alike. `suspendJobs` (D2)
  does not read this index to find jobs to park — it still walks the tree once per suspend, because
  suspending is what determines which jobs need parking in the first place; the index cannot help
  find jobs that are not yet known to be suspended. Only the resume-side lookup,
  `ProcessInstanceSuspensionJobBehavior#forEachParkedJob`, reads it, seeking from the resume cursor
  below and skipping any job the seek reaches that is not currently `SUSPENDED`.
- **Backfilling jobs that predate the index.** No 8.9 job was ever `SUSPENDED`, so the index needed
  no migration to stay correct for suspension going forward — but a job created before 8.10 never
  passed through the new `createJobRecord` hook, so on its own the index would miss it. Two
  mechanisms close that gap, and both are necessary:
  - `JobSuspendedApplier` also upserts an index entry — using the persisted job record's
    `processInstanceKey`, not the event value — whenever a job transitions to `SUSPENDED`. This
    catches every job going forward, including an `ACTIVATED` job that times out while the instance
    is suspended (the `JobTimeOut` row in D3's table already covers that transition writing
    `Job.SUSPENDED`).
  - The applier alone is not sufficient. A broker recovers by loading the latest RocksDB snapshot
    directly — no appliers run for state already folded into the snapshot — and then replays the
    log only from the snapshot's last-processed position forward; log entries at or before that
    position are physically compacted away (`LogCompactor.compactFromSnapshots` → `deleteUntil`). A
    job that was already `SUSPENDED` and already captured in a snapshot taken under pre-8.10 code
    would never have its `Job.SUSPENDED` event replayed again, so the applier would never see it. A
    startup `MigrationTask`, `JobsByProcessInstanceBackfillMigration`, follows the exact precedent
    of the pre-existing `JobBackoffRestoreMigration`: there is no cheap way to detect which jobs are
    missing, but the scan is safe to re-run on every restart via upsert. It scans every
    currently-`SUSPENDED` job at startup, before replay begins, and backfills any missing entry.
  - Together, the applier covers "becomes `SUSPENDED` after this code deploys" and the migration
    covers "was already `SUSPENDED` in a snapshot taken before this code deployed" — neither alone
    is enough, because the snapshot/replay boundary means a one-off, event-log-replay-based
    migration run once at 8.9→8.10 upgrade time would never see jobs already compacted out of the
    log by the time it runs, and the applier alone would never see jobs already `SUSPENDED` and
    snapshotted before it existed. The general lesson, worth keeping in mind for any future derived
    index built against pre-existing state: backfilling it needs both a forward-going write path
    and a startup scan for state that recovery will never replay through that path again.
- **Resume cursor.** `SuspensionMarkerValue` — the value of the existing
  `SUSPENDED_PROCESS_INSTANCES` column family, keyed by `processInstanceKey` — gains
  `lastResumedJobKey`, sentinel `-1` meaning "start from the beginning." `JobResumedApplier`
  advances it to the resumed job's own key (from the persisted record's `processInstanceKey`) every
  time a job is un-parked, so the next `RESUME_JOBS` cycle's seek continues from there.
  `setSuspensionState` resets the cursor to `-1` on every fresh `SUSPENDED` or first-time-`RESUMING`
  transition, but not on a restart of an already-in-flight resume — restarting does not call
  `setSuspensionState` again, so a stalled-then-restarted resume correctly continues from where it
  left off instead of re-scanning from zero. Watch-out, matching this ADR's habit of calling out
  non-obvious invariants (compare D3's `JobTimeOut` note above): `DbSuspensionState` reuses one
  shared mutable value object across every process instance on the partition, so
  `setSuspensionState` must explicitly reset the cursor field on every call — otherwise a stale
  cursor value left over from one process instance's prior write could leak onto a different,
  unrelated process instance's fresh marker.
- **Alternatives rejected during design** (see Source): a one-off 8.9→8.10 migration alone, without
  hooking the applier, was rejected as too big a migration that engine governance would push back
  on. Populating the index eagerly on every job activation, rather than only at creation and
  suspension, was rejected as an action in the hottest path of the engine.

## Alternatives considered

- **Gate at hand-out time.** Skip suspended jobs while collecting an activation batch, the behavior
  already used for banned instances. Rejected on the measured cost above: paid on every poll, even
  an empty one, and linear in backlog size — 10k suspended jobs would cost about 30 ms per poll on
  the single-threaded stream processor, blocking every other command on the partition.
- **Parked column family (eager).** Move a job's record to a dedicated column family at suspend time
  and back at resume time. Removes the job from the activatable index like this design does, but
  adds a new column family and a second location for job records to be kept consistent with, for no
  benefit over reusing the existing `State` enum.
- **Parked column family (lazy).** Same column family, but move the record only when a poll actually
  encounters it. Keeps the hand-out-time cost this design was built to avoid, since the move happens
  during activation rather than at suspend time.
- **Group the activatable index by process instance.** Would let a suspend or resume find its jobs
  by index prefix instead of walking the element instance tree. Rejected because it changes the
  activatable index layout and activation order for a benefit — a different lookup path for a rare
  operation — that does not offset the risk to the hot activation path.
- **Lazy eviction.** Leave the job in the index and reject or discard it at hand-out time if its
  instance is suspended. Still pays a per-job cost on every poll, the same problem as gating at
  hand-out time.

## Consequences

- One `Job.SUSPENDED` event per affected job in the same batch as the instance marker. A very large
  instance can still hit the max record batch size on suspend (same limit as migration); suspend does
  not chunk. Resume does not share this limit: it chunks across `RESUME_JOBS` cycles bounded by the
  record batch each cycle actually has, rather than by a `SUSPENDING`-style intermediate state.
- Resume no longer re-walks the tree per cycle: `JOBS_BY_PROCESS_INSTANCE` (D5) lets each
  `RESUME_JOBS` cycle seek from the resume cursor, so a large instance's total resume cost across
  its whole chain is O(n) — one seek continuing where the last cycle left off — rather than
  (jobs × cycles). This closes [#60323](https://github.com/camunda/camunda/issues/60323), the
  follow-up filed against the earlier chunked-walk revision of this ADR to track that remaining
  cost. Suspend is unchanged: it still walks the tree once, in full, per suspend (not chunked),
  because that walk is what determines which jobs need parking in the first place, and the index
  cannot answer that question. A very large instance can still hit the max record batch size on
  suspend; that remains out of scope, same as before.
- Suspend's walk visits every active element of the instance, not only job-backed ones, and blocks
  the partition while it runs. Accepted because suspend is rare; the same cost on activation would
  not be. We run on the same path as process instance migration which is fine so far.
- No downgrade once a job is parked: older brokers fail on the unknown `SUSPENDED` enum name.
- Every new exhaustive `JobState.State` switch must handle `SUSPENDED`.
- Out of scope: child-instance suspension, export to secondary storage/Operate, batch chunking for
  suspend.

## Open questions

- D4 leaves suspended jobs in their last exported state (for example `CREATED`) in secondary storage
  and `search-jobs`. Whether job-level suspension should be visible there is undecided.

## Source

- [#58088](https://github.com/camunda/camunda/issues/58088) — suppress job handout for jobs of
  suspended process instances. Parent: [#57507](https://github.com/camunda/camunda/issues/57507).
- [Suspend and Resume – suspended job behaviour](https://docs.google.com/document/d/1MmNZ9zd0xMVeGShu_6F4imgjvb7Ys3VhFaTXLiSOJVQ/edit#heading=h.rrfjz4st7vvf),
  point 5 (selected option).
- `docs/superpowers/specs/2026-08-06-suspended-job-state-design.md` — the design document this ADR
  is drawn from.
- [#59338](https://github.com/camunda/camunda/pull/59338) — `WAITING_FOR_SECRET_RESOLUTION`, the
  pattern reference for a new persisted job state plus the appliers that write it.
- [PR #59617 review thread](https://camunda.slack.com/archives/C08CKAP10DQ/p1786428784267579) —
  discussion of the element instance walk cost, log stream blocking, and API visibility that this
  ADR's Consequences and Open questions capture.
- [Design discussion thread](https://camunda.slack.com/archives/C0AJXAUUY65/p1786972579741299?thread_ts=1786454045.955999&cid=C0AJXAUUY65) —
  weighing `JOBS_BY_PROCESS_INSTANCE` (D5) against a one-off 8.9→8.10 migration and against eager
  indexing on every job activation.
- [#60323](https://github.com/camunda/camunda/issues/60323) — resume cost still O(jobs × cycles)
  after the chunked-walk revision of this ADR; resolved by D5's cursor-seeking index.

