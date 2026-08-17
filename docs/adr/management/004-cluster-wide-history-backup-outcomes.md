# Cluster-wide history backup endpoints report per-tenant outcomes

**DRI**: Houssain Barouni

**Status**: Proposed (8.10)

**Purpose**: Define the response and status-code contract of the cluster-wide history backup endpoints under `/cluster/v2`, and why it does not follow the shape of the `backupHistory` actuator.

**Audience**: Engineers working on the management API and the backup surface; operators of multi-physical-tenant clusters.

## Context

[ADR 003](./003-physical-tenant-management-endpoint-inventory.md) D2 lists four cluster-wide history backup endpoints under `/cluster/v2`, and D4 fixes their semantics: a cluster-wide backup is a set of independent per-tenant backups sharing one caller-supplied `backupId`. What it leaves open is how a fan-out over N tenants that only partly succeeds is reported — which status code, which body, and what counts as a failure at all.

The obvious template is the `backupHistory` actuator, which already fans out over every tenant. It is the wrong one. The actuator folds every tenant's state into one top-level `state` through a precedence table, because ADR 003 commits to keeping its schemas backwards compatible for clients written against single-tenant clusters. `/cluster/v2` is new in 8.10 and has no installed clients.

The contract below therefore reports what happened on each tenant: per-tenant outcomes, no aggregate, and absence treated as a normal outcome rather than an error.

## Decision

**D1. The `/cluster/v2` backup contract is designed fresh, not ported from the actuator.**

The cluster endpoints inherit the actuator's *behaviour* — one caller-supplied id, independent per-tenant backups, per ADR 003 D4 — but not its *schema*, which follows from a backwards-compatibility constraint that does not apply to a new API. That constraint is the reason for every divergence below.

**D2. A tenant that does not hold a backup was observed successfully, not failed.**

A backup existing on one physical tenant and not another is normal: D5 lets a cluster admin take a single-tenant backup, and the per-PT endpoints let a tenant operator do the same. So the contract separates *absence* — the tenant was reached and holds nothing — from *failure to observe*, where its state is unknown, and reports the two as distinct per-tenant states. Only failure to observe, and a refused backup id, make a response anything other than a plain success.

**D3. Responses carry per-tenant outcomes and no aggregated cluster-level state.**

Given D2, "is this cluster backup complete?" has no answer: a backup taken on one tenant on purpose is neither complete nor failed cluster-wide. An aggregate would need a precedence rule with nothing to justify it, and any folded value can hide the tenant an operator needed to see. Callers wanting one verdict apply their own rule to the list.

**D4. A mixed outcome is reported as 207 Multi-Status carrying the same body as success.**

| Targeted tenants |                                   Response                                    |
|------------------|-------------------------------------------------------------------------------|
| all succeeded    | the endpoint's own success code                                               |
| some succeeded   | `207` with the domain body                                                    |
| none succeeded   | `ProblemDetail` with the status they share, or `500` when their causes differ |

The body schema stays constant, so a caller parses one shape. A request narrowed to one tenant (D5) collapses to exactly the per-PT status ladder, because "some" is unreachable with a single target.

**D5. All four endpoints accept `?physicalTenantId=` to narrow the fan-out to one tenant.**

Same parameter and same absent-or-blank handling as the cluster recovery endpoints. It also closes a gap in [ADR 002](./002-management-endpoint-authorization.md): a tenant whose secondary storage is unusable cannot authorize its own `/v2` endpoints, so without narrowing there is no v2 route to exactly the tenant that needs attention — while ADR 003 D3 grants that narrowing to the actuator.

**D6. Cluster-scoped endpoints require any tenant's storage to be ready, not every tenant's.**

Readiness means a tenant's schema has been initialized, a condition a tenant can fail to reach permanently rather than transiently. Requiring all of them would let one stuck tenant hide the state of the rest, precisely when ADR 002 says the cluster-wide surface is the fallback. An unready tenant appears as its own unobservable entry in the body instead.

## Consequences

- No single field to read: a caller wanting one cluster-level verdict has to define its own rule over the per-tenant list.
- The list response is an object envelope with a separate channel for unreadable tenants, not the bare array `/v2` returns. Its items are grouped by `backupId`, so a tenant that could not be read has no group to appear in.
- The per-PT `GET`/`DELETE /v2/backups/history/{backupId}` answer 400 instead of 404 for a snapshot repository absent from the store. Under D2 the existing conflation would report an unreachable tenant as ordinary absence. Both are pre-GA on 8.10-alpha.
- ADR 003 D2's history-backup rows are superseded on acceptance: the list filter is `?prefix=&verbose=`, matching the per-PT endpoint that shipped after 003 was written, and all four rows gain `?physicalTenantId=`.
- Schemas are shared with `/v2` — backup id, prefix, snapshot detail — so those shapes cannot drift. The query parameters are not, because the per-PT endpoints declare theirs inline.

## Alternatives considered

- **Fold a cluster-level state out of the per-tenant states, as the actuator does.** Rejected: once single-tenant backups are legitimate, the precedence rule has nothing to justify it, and any folded value can mask a tenant. The actuator carries one only because installed clients read that field.
- **Treat every per-tenant deviation, absence included, as a partial failure.** Rejected: every single-tenant backup would then report as degraded, and the partial-failure signal would stop carrying information.
- **Require every physical tenant to be ready before serving a cluster-wide backup operation.** Rejected: readiness can be unmet permanently, so the operations most needed then — reading backup state, deleting a backup — are exactly the ones that would be blocked.

## Source

- [camunda/camunda#57738](https://github.com/camunda/camunda/issues/57738) — Cluster-wide history backup REST endpoints

