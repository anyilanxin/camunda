# Parallel per-broker change operations with a completion barrier

**DRI**: Panagiotis Goutis

**Status**: Proposed

**Purpose**: Adds a third axis of parallelism to dynamic cluster configuration changes — a set of
operations that every targeted broker executes concurrently, and that the plan may only advance past
once *all* targeted brokers have completed. Defines the data model, the merge (CRDT) semantics that
make concurrent completions converge under gossip, who releases the barrier, the invariants an
operation must satisfy to be eligible for parallel execution, and the compatibility boundary with the
single-group model that is being retired.

**Scope**: Restore is the only adopter (D11). Every other change continues to run one broker at a
time, unchanged. What this ADR does *not* do is listed under "Out of scope, and follow-ups".

**Audience**: Contributors working on `zeebe/dynamic-config`, cluster topology, recovery mode, and
physical tenant support.

## Context

Cluster configuration changes are expressed as `ClusterChangePlan`s. A plan is a flat queue of
`ClusterConfigurationChangeOperation`s, and execution is strictly head-of-queue:

- `ClusterChangePlan#hasPendingChangesFor(MemberId)` returns true only when
  `pendingOperations.get(0).memberId()` equals that member, so exactly **one** broker is eligible to
  act at any moment.
- The broker that applied the head operation calls `advance()`, which drops the head, increments the
  plan's `version`, and gossips the result.
- `ClusterChangePlan#merge` resolves divergence by **taking the copy with the higher `version`
  wholesale**. This is sound precisely because only one broker ever mutates a plan at a time.

ADR-0001 introduced two axes of parallelism above this queue:

1. **Across sub-configurations.** `GlobalConfiguration` and every `PartitionGroupConfiguration` each
   own an independent `ClusterChangePlan`. `ClusterConfigurationManagerImpl` drives them
   concurrently, with per-group in-flight and retry state
   (`onGoingGroupOperation`, `shouldRetryGroup`, `groupBackoffRetry`).
2. **Across partition groups within one phase.** `PhasedChangePlan.PartitionGroupParallelPhase`
   activates operations into several named groups at once.

Neither axis helps the common shape *fan out the same operation to every broker, then wait for all
of them*. Today that shape is encoded as a sequential run of per-member operations. The clearest
example is `ModeChangeRequestTransformer`, which emits N `ModeChangeOperation`s followed by N
`AwaitModeChangeOperation`s, all sequential — `2N` serialized broker round trips for a change that is
semantically one cluster-wide transition. `AwaitModeChangeOperation` exists only because there is no
barrier primitive: it is a per-member verification step appended after the fan-out so that the plan
does not complete before every broker's partitions are actually up.

The naive fix — letting several brokers take operations from the same plan concurrently — is
**incorrect** against the current merge rule. Two brokers completing at the same time each produce
`version V+1` with a *different* operation removed. `merge` picks one copy wholesale and the other
broker's completion is silently lost; the plan then waits forever for an operation that was already
applied. The `completedOperations` list diverges the same way. Any solution therefore has to turn the
plan's equal-version merge into a proper CRDT join.

## Decision

**D1. Introduce `ClusterChangeStep` as the unit of barrier, and make a plan a list of steps.**

A step holds one or more operations that execute concurrently, at most one per broker. A step is
complete when every broker it targets has completed its operation; only then may the plan move to
the next step. A single-operation step reproduces today's sequential behaviour exactly, so every
existing plan is a list of singleton steps and needs no migration of intent.

**At most one operation per broker per step is a deliberate boundary, and it has a cost.** The
manager tracks one in-flight operation per broker per sub-configuration
(`onGoingGroupOperation`), so a step holding two operations for the same broker could not run them
concurrently anyway; lifting the invariant means reworking that in-flight tracking, making
`currentStepCompleted` a set of `OperationRef` rather than `MemberId`, and returning a *set* from
`pendingChangesFor`. That is a fourth axis of parallelism, deferred.

The cost is that a plan needing `P` operations per broker must express them as `P` steps, and each
step boundary is a barrier — so no broker may start its `k+1`-th operation until *every* broker has
finished its `k`-th, even where no such dependency exists. For restore (D11) that means `P-1`
avoidable synchronisation points per phase and idle time on brokers with lighter partitions. The
`O(N)` factor this ADR removes is the dominant one; the residual `O(P)` factor is an artifact of
this boundary, and is the reason to revisit it.

The record is generic in its operation family. `PhasedChangePlan.GlobalPhase` holds
`GlobalChangeOperation`s and `PartitionGroupParallelPhase` holds `PartitionGroupOperation`s; an
untyped step would erase that distinction and push more casts onto code that already casts in
`GlobalConfiguration#nextPendingOperation` and `PartitionGroupConfiguration#nextPendingOperation`.
`ClusterChangePlan` stores the widened form, since one plan type serves both sub-configurations.

```java
/** One barrier unit: all operations execute concurrently, at most one per member. */
public record ClusterChangeStep<T extends ClusterConfigurationChangeOperation>(List<T> operations) {

  public ClusterChangeStep {
    // non-empty
    // at most one operation per MemberId  (see D6 for why this is load-bearing)
    operations = List.copyOf(operations);
  }

  public static <T extends ClusterConfigurationChangeOperation> ClusterChangeStep<T> of(T operation) { … }

  /** Fan-out constructor; validates the one-operation-per-member invariant. */
  public static <T extends ClusterConfigurationChangeOperation> ClusterChangeStep<T> parallel(List<T> operations) { … }

  public SortedSet<MemberId> members() { … }

  public boolean isParallel() { … }

  /** For storage in a ClusterChangePlan, which cannot be typed to either operation family. */
  public ClusterChangeStep<ClusterConfigurationChangeOperation> widen() { … }
}
```

**D2. `ClusterChangePlan` holds the whole step list plus an index, mirroring `PhasedChangePlan`.**

The step list is immutable for the plan's lifetime; progress is a monotonically increasing index.
This is deliberately the same shape as `PhasedChangePlan` (`phases` + `currentPhaseIndex`), for the
same reason ADR-0001 D6 gives: advancement becomes idempotent, which is what allows any broker to
perform it (D5).

```java
public record ClusterChangePlan(
    long id,
    Status status,
    Instant startedAt,
    List<ClusterChangeStep<ClusterConfigurationChangeOperation>> steps,  // immutable for the plan's lifetime
    int currentStepIndex,                           // 0..steps.size(); == size() means drained
    SortedSet<MemberId> currentStepCompleted,       // grow-only within the current step
    SortedMap<OperationRef, Instant> completions) { // OperationRef(stepIndex, operationIndex)

  /** Derived, not stored: the merge discriminator, moving only when a barrier is released. */
  public int version() {
    return 1 + currentStepIndex;
  }
}
```

**The unmarked spelling always means the old behaviour.** `init(long, List<Op>)` keeps its
signature and wraps each operation in a singleton step, so the legacy `ClusterConfiguration` path and
`RestoreManager` are untouched. The step-taking entry point is separately named `initParallel` —
separately, because the two would otherwise share an erasure, and *parallel* because that is the
capability it unlocks and it should be legible at the call site. The same applies to
`GlobalConfiguration` / `PartitionGroupConfiguration#startConfigurationChange`, whose step-taking
form is `startParallelConfigurationChange`.

This polarity is deliberate and applies throughout: every caller that wants what it always got keeps
writing what it always wrote, and only a caller opting into fan-out has to name it. The inverse —
making the step-taking form the plain one — would put a loud, explicit spelling on the boring case
and leave the behavioural change implied by whichever overload happened to typecheck.

A package-private `advance()` — complete-then-release in one move, throwing on a parallel step — is
retained for `ClusterConfiguration`, the single-group model that predates partition groups and is
scheduled for removal. It is deliberately a *separate* entry point rather than that model being
taught `completeFor`/`releaseStep`: keeping it here means the retiring path can be deleted whole and
take this method with it, instead of having to be unpicked from the barrier API. Nothing on the
current model may call it.

`version` is **derived, not stored**. It is the discriminator `merge` uses to tell a copy that has
moved on from one that has not, so it must move exactly when a barrier is released and at no other
time; deriving it from the index makes that automatic and removes the class of bug where a stored
version and the index disagree after a merge. For a plan of singleton steps it also coincides with
the counter the single-group model used — which is why such a plan round-trips through that model's
encoding unchanged (D9) — but that is a consequence, not the reason.

**D3. The external read API is preserved as derived views, so no consumer outside the module
changes.**

- `pendingOperations()` — flatten `steps[currentStepIndex..]`, **excluding** current-step operations
  whose member is already in `currentStepCompleted`.
- `completedOperations()` — operations of `steps[0..currentStepIndex)` plus the completed operations
  of the current step, ordered by `(stepIndex, opIndex)`, with timestamps taken from `completions`.

Ordering is derived from position in the plan, never from insertion order. This is what makes two
brokers that release the same barrier independently produce byte-identical lists. `dist/ClusterApiUtils`
(REST `/cluster` change view), `RestoreStatus`, and `ClusterConfiguration#isAfterRestore` all consume
only these two accessors and are therefore untouched.

**D4. Completion is recorded per member without moving any version; only barrier release moves
versions.**

|                           today                           |                                                               new                                                               |
|-----------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| `hasPendingChangesFor(m)` — head operation belongs to `m` | current step has an operation for `m` and `m ∉ currentStepCompleted`                                                            |
| `advance()` — drop head, `version + 1`                    | `completeFor(m)` — add `m` to `currentStepCompleted`, record timestamp; **no version movement**                                 |
| —                                                         | `releaseStep()` — `currentStepIndex + 1`, clear `currentStepCompleted`; legal only when `step.members() ⊆ currentStepCompleted` |

That partial progress moves no version is the load-bearing property of the whole design. Sub-config
`version` (`GlobalConfiguration`, `PartitionGroupConfiguration`) already only moves at plan
boundaries, and `version()` is derived from `currentStepIndex`, which only moves on release.
Consequently, while a barrier is open, both the sub-config merge and the plan merge stay on their
structural branch, so every broker's per-member state update and every broker's completion record
survive the merge.

Merge becomes:

```
other == null            -> this                                     (unchanged)
version() differs        -> higher version wins wholesale            (unchanged; version ↔ index 1:1)
version() equal, id differs
                         -> higher id wins                           (new, unreachable — see below)
version() equal, id equal
                         -> structural join:
                              currentStepCompleted = union
                              completions          = union (earliest timestamp wins on collision)
```

Note the pre-change merge compared **only** the version — it had no `id` comparison at all, and
returned the receiver when versions were equal. (It is `PhasedChangePlan#merge` that orders by id;
they are easy to confuse.) The equal-version id tiebreak above is new and is not reachable in
practice: a plan id is assigned from the enclosing sub-configuration's version, and the sub-config
merge only delegates here when those versions are equal, so the ids agree. It exists so that merge
is *commutative* rather than receiver-biased, which the property tests below require.

The structural branch is a proper join — commutative, associative, idempotent — because both fields
are grow-only. For a plan of singleton steps the structural branch is only ever reached with
identical content, so such a plan behaves bit-identically to before this change.

**D5. Any broker releases the barrier, on every merge, without coordinator involvement.**

`ClusterConfigurationManagerImpl#updateLocalCurrentConfiguration` already runs `maybeAdvancePhase`
after every local update and every gossip merge. A sibling is added with **no** coordinator check:

```java
/** Releases any sub-config whose current parallel step is complete. Idempotent; safe on every broker. */
private void maybeReleaseSteps(CurrentClusterConfiguration config) {
  // global configuration + every partition group
}
```

It is called from two places: `updateLocalCurrentConfiguration`, which covers every local update and
every gossip merge that changed something, and the *unchanged* branch of
`onGossipReceivedCurrent` — without the second, a release whose persist failed would never be retried
once the cluster converged (footgun 8). A broker that completes the last operation of a step also
releases it inline, in the same update that records its completion, so a singleton step still costs
one persist-and-gossip rather than two.

Rationale for coordinator-free release:

- **Self-healing.** If the broker that completed last crashes after gossiping its completion but
  before releasing, a coordinator-only or completer-only release would stall the plan forever. Every
  broker re-evaluating on every merge cannot stall.
- **Convergent.** Release is a pure function of converged state, so concurrent releases by several
  brokers all produce the same result: `currentStepIndex + 1`, an empty completed set, and — thanks
  to D3's positional ordering — identical derived views.
- **No new liveness dependency.** ADR-0001 D7 already records the coordinator as a liveness
  dependency for *phase* transitions and names removing it as the wanted follow-up. Putting the
  inner-loop barrier on the coordinator would deepen exactly the dependency D7 wants shallower.

Phase advancement (`maybeAdvancePhase`) stays coordinator-only; ADR-0001 D7 is unchanged. Step
release must run **before** phase advancement, because phase completion is defined as "the phase's
sub-configs have no pending changes", and releasing the final step is what drains them.

**D6. An operation is eligible for a parallel step only if it mutates nothing but its own member's
state.**

This is the correctness precondition for the structural merge and for order-independent simulation.
The one-operation-per-member invariant of D1 plus this rule together give disjoint write sets across
a step's operations, which is what makes the step commutative and therefore simulatable in any
deterministic order (D8).

`ConfigurationChangeAppliers.MemberOperationApplier` enforces exactly this rule structurally — its
`init` and `apply` wrap the applier's transform as `cluster -> cluster.updateMember(memberId(), …)`
— but that interface exists **only on the legacy path**. Every new-model applier implements
`PartitionGroupConfigurationChangeApplier` or `GlobalConfigurationChangeApplier` directly and calls
`updateMember` by hand, so on the model this ADR actually targets there was no marker to point at.

Two new interfaces supply it: `MemberScopedGroupApplier` and `MemberScopedGlobalApplier`, each
adding only a `memberId()` accessor. They are **declarative rather than structural**, because the
write-set rule is broader than "calls `updateMember`": `addMember` writes exactly one entry of the
members map too, and the members map merges entry by entry, so an applier that may have to add its
own member (`PartitionJoinApplier`, `PartitionBootstrapApplier`) is member-scoped by write set even
though it cannot be expressed as a single `updateMember` wrap. Forcing a structural wrap would
either exclude those wrongly or require rewriting appliers whose write set is already correct.

Because the marker is a claim rather than a proof, the coordinator checks it twice, both before
anything is persisted or gossiped (D8):

1. **Declared** — a plan containing a parallel step whose operations do not all resolve to a
   member-scoped applier is rejected outright. The applier's `memberId()` must additionally equal
   the operation's own: the marker promises "I write one member's entry", not "I write *this*
   member's entry", and a step is only disjoint if each operation writes its own target's.
2. **Observed** — while simulating a parallel step, the sub-configuration before and after each
   operation is compared, and the plan is rejected if anything changed outside that operation's own
   member entry. Implemented symmetrically for both sub-configuration kinds, so the global path is
   held to the same standard the moment an applier there is marked, rather than silently getting the
   weaker of the two checks.

Ineligible — must stay in singleton steps — is anything writing sub-config-level fields:
`UpdateRoutingStateApplier`, `UpdateIncarnationNumberApplier`,
`UpdatePartitionDistributorConfigApplier`, `DeleteHistoryApplier`, `StartPartitionScaleUpApplier`,
`PreScalingApplier`, `PostScalingApplier`, and `PartitionForceReconfigureApplier`, which rewrites
*other* members' partition maps.

Marked in this change are only the appliers the first adopter needs and whose write set was read and
confirmed: `PartitionPreRestoreApplier`, `PartitionRestoreApplier`, `EnterRecoveryApplier`,
`ExitRecoveryApplier`, `AwaitModeChangeApplier`. The remaining member-scoped appliers are left
unmarked deliberately — marking an applier is a claim that should be made when something needs it,
by someone who has checked it, not speculatively.

**D7. Phases carry steps; every existing transformer keeps its current behaviour.**

```java
record GlobalPhase(List<ClusterChangeStep<GlobalChangeOperation>> steps)
record PartitionGroupParallelPhase(Map<String, List<ClusterChangeStep<PartitionGroupOperation>>> groupSteps)
```

Both keep a derived flat view — `GlobalPhase#operations()` and
`PartitionGroupParallelPhase#groupOperations()` — that flattens the barriers away. Everything that
only needs to report what a plan will do reads those and is untouched by this change:
`dist/ClusterApiUtils`, `gateway-rest/ClusterModeChangeMapper`, and the coordinator's
`flattenPhases`. Both are constructed through named factories rather than their canonical
constructor: `of(...)` takes a flat operation list and wraps it in singleton steps — the default,
and what every existing transformer calls — while `parallel(...)` takes explicit steps. Only
`ProtoBufSerializer` uses the canonical constructor, where it is rehydrating stored steps rather
than choosing a behaviour.

(Note the two axes `PartitionGroupParallelPhase.of(...)` straddles: the *groups* of such a phase
always run in parallel with each other, which is what the type is named for and which `of` does not
change; `of` versus `parallel` only says whether the brokers *within* each group take turns.)

`ConfigurationChangeCoordinator.ConfigurationChangeRequest#phases`'s default implementation likewise
wraps each operation returned by `operations(ClusterConfiguration)` in a singleton step. All existing
transformers keep returning a flat `List<Op>` and keep their current behaviour. Opting in means
overriding `phases()` and building `ClusterChangeStep.parallel(...)`.

**D8. Simulation walks a parallel step in deterministic member order and reuses the real release
code.**

`ConfigurationChangeCoordinatorImpl#simulateGlobalPhase` and `#simulatePartitionGroupOperations`
already loop on `nextPendingOperation()`. They keep doing so; `nextPendingOperation()` returns the
first not-yet-completed operation of the current step in `MemberId` order. Once the step is complete
the simulator calls the same `releaseStep()` the manager calls. There is deliberately no second
implementation of the barrier for the dry-run path — a divergence between simulated and real
advancement would be silent and very hard to find.

Soundness rests entirely on D6: disjoint write sets make any order of a step's operations produce the
same final configuration.

**D9. `ClusterChangePlan`'s proto gains fields additively; the phase protos change outright.**

`ClusterConfigurationManagerService.USE_NEW_CONFIG` is now `true` — its javadoc still claims it is
kept `false` in production, which is stale — so the new model *is* persisted and gossiped. Two
different compatibility stories therefore apply, and which one applies is decided by whether the
message has ever shipped in a release, not by which model it belongs to.

`ClusterChangePlan` shipped in 8.8 and 8.9 and is embedded in `GlobalConfiguration` and
`PartitionGroupConfiguration` as well as in the legacy `ClusterConfiguration`, so its message gains
fields additively and keeps writing the legacy ones from the derived views of D3 (the same
dual-write strategy as ADR-0001 D4):

```proto
message ClusterChangeStep {
  repeated TopologyChangeOperation operations = 1;
}

message OperationCompletion {
  int32 stepIndex = 1;
  int32 operationIndex = 2;
  google.protobuf.Timestamp completedAt = 3;
}

message ClusterChangePlan {
  int64 id = 1;
  int32 version = 2;                                                 // written from version(); read only for legacy decode
  ChangeStatus status = 3;
  google.protobuf.Timestamp startedAt = 4;
  repeated CompletedTopologyChangeOperation completedOperations = 5;  // written from completedOperations()
  repeated TopologyChangeOperation pendingOperations = 6;             // written from pendingOperations()
  repeated ClusterChangeStep steps = 7;
  int32 currentStepIndex = 8;
  repeated string currentStepCompleted = 9;
  repeated OperationCompletion completions = 10;
}
```

Decode: a payload is the pre-steps shape iff `steps` is empty **and** at least one of the operation
lists is non-empty (see footgun 14 for why the step count alone is not a sufficient discriminator).
Such a payload is migrated by wrapping each operation as a singleton step, setting `currentStepIndex`
from `completedOperations.size()`, and rebuilding `completions` from field 5. This is a one-way
migration of a persisted 8.8/8.9 configuration on first boot, not an ongoing compatibility path.

`GlobalPhase` and `PartitionGroupOperationList` change outright, reusing field 1, because the whole
phased model (`PhasedChangePlan`, `PhasedChangeState`, the phase messages) is new in 8.10 and the
newest stable branch is `stable/8.9` — no released payload exists to stay compatible with. Verify
before release that this still holds: `git tag --contains <commit introducing PhasedChangePlan>` must
return no release tag, and `git branch -r --contains` no `stable/*`.

```proto
message GlobalPhase {
  repeated GlobalChangeStep steps = 1;             // was: repeated GlobalChangeOperation
}

message GlobalChangeStep {
  repeated GlobalChangeOperation operations = 1;
}

message PartitionGroupOperationList {
  repeated PartitionGroupChangeStep steps = 1;     // was: repeated PartitionGroupChangeOperation
}

message PartitionGroupChangeStep {
  repeated PartitionGroupChangeOperation operations = 1;
}
```

Field numbers are deliberately *not* reserved. Reserving is for messages with readers or stored
payloads in the wild, and these have neither. The only scenario it could touch is a dev cluster
upgraded in place across this change — and there it would not help: the enclosing plan and state
semantics changed too, so such a configuration is unreadable regardless of what happens to one field
number. Reserving would buy a marginally different flavour of failure on an already-broken path, at
the price of a permanent tombstone in the schema that every future reader has to reconstruct the
reason for. Wipe the dev cluster instead.

**A fan-out is not represented on the pre-steps path, and no attempt is made to.** The gossip
dual-write of ADR-0001 D4 means a broker predating steps reads `toLegacyDefault()` out of gossip
field 1 and merges the plan it finds there by taking the higher version, keeping its own copy on a
tie. A barrier cannot be expressed to such a reader: the whole reason this ADR exists is that the
pre-steps merge loses one of two concurrent completions, so any projection of a fan-out into it
would be a guess dressed as a fact.

The pre-steps fields are therefore written exactly as before — the derived views plus `version()` —
which is *exact* for a plan of singleton steps, and that is every plan the pre-steps model can
itself produce. Nothing new is added to teach them about barriers. Parallel steps are new-model
functionality and stay there.

The consequence is a real boundary rather than a silent degradation: a fan-out in flight is not
visible to a broker that predates steps. That is a release-scoping question about which upgrade
paths 8.10 supports, not something serialisation can paper over — see Consequences. It is
deliberately not solved by growing the compatibility layer, because that layer is on its way out and
every line added to it is a line that has to be deleted again.

**D10. A barrier waits indefinitely; there is no step deadline.**

Each broker retries its own operation with the existing per-sub-config exponential backoff, and the
barrier simply does not release. This is identical to today's behaviour when the head operation's
broker is unavailable: no new terminal state, no persisted deadline, no cross-broker clock
assumptions. The operator escape hatch remains `cancelChange`, which is unchanged.

**D11. First adopter: restore.**

Restore is the clearest case for the fan-out: every broker taking part is out of processing mode
for the partitions being restored, so nothing about restoring broker A's copy requires broker B's to
be finished first. Serializing them only spent time.

The plan stays phase-major and each phase is fanned out. The partition work is *zipped by position*
rather than fanned out entirely, because a step holds at most one operation per broker: step `k`
handles each broker's `k`-th partition, so a group needs as many steps as the busiest broker has
partitions. Within a phase the operations commute, so which partition lands in which step does not
matter.

```java
// P = the most partitions any one broker holds in the group
for k in 0..P:  ClusterChangeStep.parallel( brokers with >k partitions -> PartitionPreRestore(m, partitions(m)[k]) )
for k in 0..P:  ClusterChangeStep.parallel( brokers with >k partitions -> PartitionRestore(m, partitions(m)[k], backups) )
ClusterChangeStep.parallel( brokers -> ModeChangeOperation(m, PROCESSING) )
ClusterChangeStep.parallel( brokers -> AwaitModeChangeOperation(m, PROCESSING) )
ClusterChangeStep.of( UpdateIncarnationNumberOperation(firstBroker) )
```

`PartitionPreRestoreApplier`, `PartitionRestoreApplier`, `EnterRecoveryApplier`,
`ExitRecoveryApplier` and `AwaitModeChangeApplier` are member-scoped, so D6 is satisfied. The
incarnation bump is not — it writes group-level state — so it keeps a step of its own, which is also
what the eligibility check would force.

`AwaitModeChangeOperation` is retained: the barrier subsumes its *sequencing* role but not its
*verification* role — it is still what confirms each member's partitions came up in the target mode.

Round trips per group drop from `2·N·P + 2·N + 1` to `2·P + 3`; for three brokers holding three
partitions each, 25 to 9. With one broker per group the zip degenerates to singleton steps, so a
single-broker restore is byte-identical to before.

`ModeChangeRequestTransformer` is deliberately **not** converted in the same change. Its appliers
are already marked, so opting in is a one-method override, but concurrent recovery entry is a
transient-behaviour change rather than a pure latency win (see footgun 9) and wants its own review.

## Implementation outline

Ordered so that each item is independently reviewable and the tree stays green. Items 1–5 carry no
behavioural change — every plan they can build is a plan of singleton steps — and the behavioural
change lands in 6–9.

1. **`ClusterChangeStep`** (`state/`) — new record, the two factories, the one-operation-per-member
   invariant, `members()`, `isParallel()`, `widen()`. Unit tests for the invariant.
2. **`ClusterChangePlan`** (`state/`) — rework to D2's shape. Keep the `init`, `initForRestore`,
   `isRestore`, `completed`, `cancel` signatures — but note `completed()` changes behaviour: its
   timestamp is now derived rather than read from the wall clock (footgun 13). Add `initParallel`,
   `completeFor`, `releaseStep`,
   `currentStepIsComplete`, and `pendingOperationFor(MemberId)`. Implement
   `pendingOperations()`/`completedOperations()` as D3's derived views and `version()` as derived.
   Rework `merge` to D4. Property-test `merge`.
   *Behaviour must be identical for all-singleton plans — this is the assertion the whole change
   rests on, so test it explicitly.*
3. **`GlobalConfiguration` / `PartitionGroupConfiguration`** (`state/`) — `advanceConfigurationChange`
   applies the transform then `completeFor(memberId)` instead of `advance()`. Add an idempotent
   `releaseStepIfComplete()` that performs the plan-drained end-of-plan work (clear `pendingChanges`,
   set `lastChange`, drop `LEFT` members / partition-less members, bump the sub-config version) that
   `advance()` does today, plus `hasCompletedCurrentStep()` so the manager can skip a pointless
   dispatch. Rewrite `pendingChangesFor` as a per-member lookup (see footgun 12).
   *Note the signature consequence: `advanceConfigurationChange` needs the acting `MemberId`, which
   it does not take today. Thread it from the manager rather than reading it from the head operation.*
4. **`PhasedChangePlan` / `CurrentClusterConfiguration`** (`state/`) — phases hold steps (D7), with
   the derived flat views and the `of(...)` / `parallel(...)` factories; `applyPhase` widens a phase's steps
   into the plan; `toPhases` builds singleton steps and keeps its existing "maximal run of the same
   operation kind becomes one phase" behaviour.
5. **`ProtoBufSerializer` + `topology.proto`** — D9. Round-trip tests including the pre-steps decode
   path and the `SortedSet`/`SortedMap` re-sort on decode (see footguns).
6. **`MemberScopedGroupApplier` / `MemberScopedGlobalApplier`** (`changes/`) — the D6 markers; mark
   the restore-path appliers.
7. **`ConfigurationChangeCoordinatorImpl`** — reject a parallel step whose operations are not all
   member-scoped, and verify the observed write set while simulating one (D6); `nextPendingOperation()`
   semantics in the simulate loops; release via the shared `releaseStepIfComplete()` (D8).
8. **`ClusterConfigurationManagerImpl`** — `maybeReleaseSteps`, invoked from
   `updateLocalCurrentConfiguration` **before** `maybeAdvancePhase`, dispatched through
   `updateMultiConfiguration` (see footguns for why not inline). A broker that completes the last
   operation of a step also releases it inline, in the same update that records its completion, so
   a singleton step still costs one persist-and-gossip rather than two.
9. **`RestoreRequestTransformer` / `ClusterRestoreRequestTransformer`** — build steps per D11.
10. **`AGENTS.md` / `adding_new_operation.md`** — document how a transformer opts into a parallel step
    and the D6 eligibility rule, so the next contributor does not have to rediscover it.

### Test plan

Implemented in this change:

- **Merge properties** (`ClusterChangePlanMergePropertyTest`, jqwik) — `merge` is commutative,
  associative and idempotent over copies of one plan holding different subsets of the completions,
  and merging every completion always leaves the barrier releasable. This is where the correctness of
  the design lives; a hand-written example suite is not sufficient. Both properties were
  mutation-checked: reverting the structural join to the pre-change receiver-biased branch fails
  them.
- **Singleton-step equivalence** (`ClusterChangePlanTest.SequentialEquivalence`) — for a plan of
  singleton steps, `version()` advances one per completed operation, exactly one broker is eligible
  at a time, and the two derived views report what they always did.
- **Barrier semantics** (`ClusterChangePlanTest.Barrier`) — every broker of a step is offered its own
  operation; `completeFor` moves no version; a completed broker is no longer offered its operation;
  release is refused until all have completed and then costs exactly one version step; completed
  operations are ordered positionally, not by completion order.
- **Convergence** (`ClusterChangePlanTest.Convergence`) — completions merge to the same state under
  every permutation; independent releases of the same converged state are identical; a stale copy
  cannot resurrect a released barrier.
- **Sub-configuration barrier** (`PartitionGroupConfigurationTest.ParallelStepBarrier`) — partial
  progress moves no group version, release is a safe no-op while a broker is outstanding, draining
  the last step completes the change, two brokers release identically, and `cancelPendingChanges`
  still wins over a concurrent release.
- **Release survives an unchanged merge** (`ClusterConfigurationManagerImplNewConfigTest`) — a broker
  holding a complete-but-unreleased barrier releases it on a gossip round that changes nothing
  locally: the shape left behind when the last completer crashes after gossiping, or when a release
  failed to persist. Mutation-checked.
- **Completions arriving by gossip** (same class) — a broker that has completed its own operation
  releases when its peer's completion arrives, in either order, and both brokers converge on the same
  configuration including the `lastChange` timestamp.
- **Eligibility** (`NewModelConfigurationChangeCoordinatorTest`) — a plan with a parallel step
  containing a non-member-scoped operation is refused and nothing is persisted; a plan of
  member-scoped operations is admitted and the barrier visibly holds for the peer.
- **Restore plan shape** (`RestoreRequestTransformerTest`) — the fan-out step structure, and the
  uneven-partition layout where lighter brokers drop out of the later steps.
- **Serialisation round-trip** (`ProtoBufSerializerPropertyTest`) — the jqwik domain now generates
  multi-operation steps and self-consistent plan progress, so the new fields and the `SortedSet` /
  `SortedMap` re-sort on decode are covered by the existing property.

Deliberately not covered, and why:

- **Applier target-member mismatch.** The declared check requires `applier.memberId()` to equal the
  operation's, but the appliers registry always constructs an applier from the operation's own
  member, so the mismatch is unreachable through the public API. It is defence-in-depth against a
  future wiring mistake and is untested for that reason.
- **Persistence failure during release.** `PersistedCurrentClusterConfiguration` is final with no
  seam, and filesystem-permission injection is a no-op under a root CI container. The release-retry
  path is instead tested by reproducing the state it leaves behind (a complete-but-unreleased barrier
  read from disk), which exercises the same code without the fragile injection.
- **Multi-broker acceptance test** in `qa/acceptance-tests`. Listed as a follow-up below; the
  manager-level tests cover gossip-driven release with real persistence and merge, but not a real
  cluster performing a real restore.

## Footguns

Ordered roughly by how expensive each is to discover later.

1. **`currentStepIndex` legally equals `steps.size()`.** `PhasedChangePlan` validates its index with
   `Objects.checkIndex(currentPhaseIndex, phases.size())`. Copying that here is wrong: a fully drained
   plan is exactly `currentStepIndex == steps.size()`, and `checkIndex` rejects it. Validate
   `0 <= currentStepIndex <= steps.size()` and define `hasPendingChanges()` as
   `currentStepIndex < steps.size()`.

2. **Never bump a version on partial progress.** If `completeFor` moves the plan version or the
   sub-config version, the merge leaves its structural branch and silently discards peers'
   completions — reintroducing precisely the bug this ADR exists to avoid. It will not fail loudly:
   the plan just stalls waiting for an operation that already ran. Guard it with a test that asserts
   version stability across `completeFor`.

3. **Release must be dispatched, not called inline.** `updateLocalCurrentConfiguration` →
   `maybeReleaseSteps` → update → `updateLocalCurrentConfiguration` is re-entrant. The existing
   `maybeAdvancePhase` is safe only because `updateMultiConfiguration` posts through `executor.run`.
   `maybeReleaseSteps` must do the same. Calling `persistedCurrentConfiguration.update` inline from
   inside a merge will recurse and can persist a partially-formed configuration.
   (`updateLocalCurrentConfiguration` early-returns when the configuration is unchanged, which is what
   stops an idempotent no-op release from looping — do not remove that guard. Note this is a
   different early-return from the one footgun 8 is about: this one guards the *local update* path
   against re-entry, that one is the *gossip receive* path skipping an unchanged merge. Release must
   be suppressed by the first and must survive the second.)

4. **Repeated proto fields lose set and sort semantics.** `currentStepCompleted` is a
   `SortedSet<MemberId>` and `completions` a `SortedMap`; both encode as repeated fields. Decode must
   re-sort and de-duplicate. Skipping this yields records that are semantically equal but fail
   `equals`, which breaks `updateLocalCurrentConfiguration`'s no-op short-circuit and
   `PhasedChangePlan#merge`'s same-id-different-phases guard (it throws `IllegalStateException`).

5. **The applier contract is weaker than it looks, and nothing said so.**
   `ConfigurationChangeAppliers.ClusterOperationApplier#apply` promises *"It is guaranteed that the
   ClusterConfiguration updated by `init()` remains the same until this operation is completed."*
   That promise remains true where it is written — the legacy path is not on this ADR's path at all
   and still has a single writer. The new-model `PartitionGroupConfigurationChangeApplier` and
   `GlobalConfigurationChangeApplier` never stated it either way, which is worse: under a parallel
   step the group **does** change concurrently, as other members' results arrive by gossip mid-apply,
   and the only stable thing is the applier's own member entry. Say so explicitly on those two
   interfaces, or a future applier will read group state during `apply()` and be subtly wrong.

6. **A member that disappears mid-step stalls the plan.** `releaseStep` requires
   `step.members() ⊆ currentStepCompleted`. `GlobalConfiguration` is the authority for membership and
   only removes members at plan completion, so a member cannot legitimately vanish mid-plan — but a
   plan that both fans out to member `m` and removes `m` in a later step is now easy to author by
   mistake. Do **not** "fix" this by treating members absent from `GlobalConfiguration.members()` as
   vacuously complete: that would release barriers on transient absence. Validate it at plan
   construction instead, and accept `cancelChange` as the recovery path (D10).

7. **`ClusterChangePlan#merge` does not order by `id` — `PhasedChangePlan#merge` does.** The two are
   easy to confuse. `ClusterChangePlan`'s pre-change merge compared only the version and returned the
   receiver on a tie. Introducing an id comparison as the *primary* rule would break restore, whose
   `RESTORE_CHANGE_ID` is `-2` and would therefore lose to every normal plan. The id tiebreak added
   here sits strictly *below* the version comparison, where it is unreachable, and exists only to
   make merge commutative for the property tests.

8. **Release needs no timer, but it does need to run on unchanged merges.** Do not hang step
   release off `ClusterConfigurationManagerImpl.backoffRetry` — that instance is shared with
   global-operation retries and `scheduleAdvancePhase`, and coupling barrier latency to unrelated
   operation failures would be wrong. Release rides gossip instead. But that only works if it runs
   on *every* gossip round: `onGossipReceivedCurrent` short-circuits when the merge changes nothing,
   and driving release only from the changed branch means a release whose persist failed is never
   retried once the cluster converges — the barrier then sits complete and unreleased forever, with
   nothing to perturb it. Call it on the unchanged branch too. It is a few boolean checks, and false
   as soon as the step is released.

9. **Concurrent recovery entry is a real behavioural change, not just a faster one.** Today brokers
   enter recovery one at a time, so there is a window in which some brokers are still processing.
   After D11 they transition together. That is the intent, but it changes the cluster's transient
   behaviour during recovery entry, so it needs a review with the recovery/restore owner rather than
   being treated as a pure latency optimisation.

10. **Metrics observers are now concurrent per sub-config.**
    `topologyMetrics.observeOperation(operation)` is created per operation. With a parallel step there
    are up to N live observers per sub-config on N different brokers (one each locally), which is
    fine, but any per-sub-config single-slot assumption in `TopologyManagerMetrics` would break.
    Verify before relying on the operation-duration metric for parallel steps.

11. **`pendingOperations()` must exclude completed current-step operations.** If it does not, the REST
    change view and `RestoreStatus` report operations that already ran, and
    `ClusterConfiguration#isAfterRestore` — which tests `pendingOperations().size() == 1` — can
    misfire. This is the derived view most likely to be implemented as a naive
    `steps[currentStepIndex..].flatten()`.

12. **`pendingChangesFor(MemberId)` must become a per-member lookup, not a head-of-queue read.** Both
    sub-configurations currently implement it as "if the plan has pending changes *for* this member,
    return `nextPendingOperation()`" — which is sound only while exactly one broker is ever eligible.
    Under a parallel step the second half stops matching the first, and a broker is handed *another
    broker's* operation to apply. It compiles, it type-checks, and the applier will happily start
    work on behalf of a peer.

13. **Completing a plan must not read the wall clock.** `ClusterChangePlan#completed()` originally
    stamped `Instant.now()`. With any broker able to release the final barrier, two brokers releasing
    a moment apart stamp different `completedAt` values — and neither sub-configuration merge
    reconciles `lastChange` (at equal versions each side keeps its own), so the two never converge and
    the cluster reports two different completion times for one change, forever. Derive it from the
    latest entry in `completions`, which *is* a merged field: release then becomes the pure function
    of converged state that D5 claims it is. Nothing fails loudly if this is wrong; the brokers simply
    disagree.

14. **The proto discriminator for a pre-steps payload is "no steps *and* some operations".** Testing
    the step count alone misreads a step model plan that legitimately holds no steps as legacy and
    silently drops its `currentStepIndex`, `currentStepCompleted` and `completions` on decode.

## Out of scope, and follow-ups

Named here so a reviewer can see the edges of the change rather than infer them.

1. **Concurrency across partitions on one broker.** The fourth axis described in D1. Removing the
   one-operation-per-broker invariant would collapse restore's remaining `O(P)` factor and remove the
   per-index lockstep. Before building it, confirm with the restore owner that
   `RestoreChangeExecutor.restore` is safe and useful to invoke concurrently for several partitions on
   one broker — restore is I/O bound, and `P` concurrent restores may buy nothing.
2. **`ModeChangeRequestTransformer` adoption.** Its appliers are already marked, so opting in is a
   one-method override. Held back because concurrent recovery entry is a transient-behaviour change,
   not a pure latency win (footgun 9), and wants the recovery owner's review.
3. **Refusing a fan-out in a mixed-version cluster.** See Consequences. Needs version negotiation the
   module does not have; belongs with the retirement of the ADR-0001 D4 dual-write path.
4. **`qa/acceptance-tests` coverage** — restore on a multi-broker cluster.
5. **`ClusterConfigurationManagerService.USE_NEW_CONFIG` javadoc is stale** — it claims the flag is
   kept `false` in production while it is `true`. Not corrected here to keep this change's diff to its
   subject, but it misleads anyone reasoning about which model is live, which D9 depends on.

## Alternatives considered

- **Per-member completion marker in `BrokerState` / `BrokerPartitionState`.** Record "member `m`
  finished step `s`" on the member's own state and let the existing per-member version merge do the
  work — no CRDT in the plan at all. Rejected: it puts plan bookkeeping into member state, the markers
  must be cleared at every step boundary (itself a distributed write with the same convergence
  problem, just moved), and the change view still needs plan-side data to render, so the plan cannot
  stay ignorant of completions anyway.

- **Coordinator collects explicit acknowledgement RPCs.** Brokers ack completion to the coordinator,
  which advances when all acks are in. Rejected: acks are not persisted, so a coordinator failover
  loses the barrier and the plan stalls with no way to reconstruct who was done; and it introduces a
  second control path beside gossip for state that gossip already carries.

- **One plan queue per broker inside each sub-config (`Map<MemberId, ClusterChangePlan>`).** Rejected:
  it discards cross-broker ordering *within* a phase (which several existing plans rely on),
  multiplies plan state by cluster size, and the barrier still has to be expressed somewhere on top.

- **Derive the barrier from the existing `completedOperations` list** (union by operation, member `m`
  done iff its operation appears). Rejected: it couples an observability field to control flow, makes
  the merge's de-duplication semantics subtle, and gives no place to record progress for an operation
  that is retried. An explicit `currentStepCompleted` is cheaper to reason about and to test.

- **Consume steps from the head of a mutable list** (`List<Step> pendingSteps`, drop the head on
  release) rather than index into an immutable list. Rejected: dropping the head makes release
  non-idempotent, which is exactly the property D5 needs in order to let any broker release.

## Consequences

- A third axis of parallelism is available: across sub-configs (ADR-0001), across partition groups
  within a phase (ADR-0001), and now across brokers within a step. Fan-out-then-wait operations go
  from `O(N)` to `O(1)` broker round trips.
- The plan's merge is now a genuine CRDT join on its equal-version branch. Its correctness is carried
  by property tests rather than by the "only one writer at a time" argument, which no longer holds.
- Barrier release has no coordinator dependency, so the inner execution loop is strictly more
  available than phase advancement. ADR-0001 D7's known coordinator liveness dependency remains, but
  is not deepened, and this establishes the pattern for removing it.
- `ClusterChangePlan`'s shape changes, but its read API does not. `dist/ClusterApiUtils`,
  `gateway-rest/ClusterModeChangeMapper`, `RestoreStatus`, and the legacy `ClusterConfiguration` are
  untouched.
- A new eligibility rule now applies to operations: `MemberScopedGroupApplier` /
  `MemberScopedGlobalApplier` membership determines whether an operation may appear in a parallel
  step. Contributors adding operations must know it, which is why the last step of the implementation
  outline updates the module docs.
- Restore is the only adopter. Every other transformer still produces singleton steps and behaves
  exactly as before, so the change is a latency win where it was opted into and a no-op everywhere
  else.
- **Running a fan-out is incompatible with a broker that predates steps.** Such a broker reads the
  pre-steps gossip projection, which cannot represent a barrier (D9), so while a fan-out is in
  flight it will not observe the completions. Restore is the only adopter and requires the cluster
  to be in recovery, so the exposure is narrow: a restore issued during a rolling upgrade from a
  release without steps. The clean answer is to refuse a parallel step until every member is
  steps-aware; this module has no version negotiation to hang that on, and building one belongs with
  the retirement of the dual-write path (ADR-0001 D4) rather than inside this change. Recorded as a
  release-scoping decision for the DRI. It is explicitly *not* addressed by extending the
  compatibility layer, which is scheduled for removal.
- **A completed change's timestamp now means "when the last operation finished", not "when a broker
  noticed".** `completed()` derives `completedAt` from the latest recorded completion instead of the
  wall clock, because any broker may release the final barrier and two of them doing so a moment
  apart would otherwise report times that never reconcile (footgun 13). This is a small, deliberate
  semantic change to `lastChange.completedAt` as surfaced by the REST change view.
- **Restore keeps an `O(P)` factor and gains per-index lockstep** as a direct consequence of D1's
  one-operation-per-broker boundary. This is a smaller cost than the `O(N)` factor removed, but it is
  a real one, and it is the first follow-up below.
- Barriers can stall indefinitely by design (D10). Diagnosing a stuck change now requires knowing
  *which* members of the current step have not completed; the derived `pendingOperations()` view
  surfaces exactly that, and it is the reason D3 excludes already-completed operations.

## Source

- [ADR-0001: Extend cluster configuration to support multiple partition groups](./0001-multi-partition-group-cluster-configuration.md)
- [Issue #56018](https://github.com/camunda/camunda/issues/56018)

