/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.state.mutable;

import io.camunda.zeebe.engine.state.immutable.JobState;
import io.camunda.zeebe.engine.state.immutable.JobState.State;
import io.camunda.zeebe.protocol.impl.record.value.job.JobRecord;
import org.agrona.DirectBuffer;

public interface MutableJobState extends JobState {

  /**
   * @deprecated inserts the activatable job into the legacy {@code JOB_ACTIVATABLE} column family.
   *     Reachable only from the released, unversioned/V1/V2 job appliers so that replaying their
   *     events reproduces the original state mutation. New appliers must use {@link
   *     #insertJobRecordActivatable(long, JobRecord)} and {@link
   *     #makeJobActivatableByPriority(DirectBuffer, long, String, int)} directly.
   */
  @Deprecated
  void create(long key, JobRecord record);

  void activate(long key, JobRecord record);

  /**
   * @deprecated see {@link #create(long, JobRecord)}.
   */
  @Deprecated
  void recurAfterBackoff(long key, JobRecord record);

  /**
   * @deprecated see {@link #create(long, JobRecord)}.
   */
  @Deprecated
  void timeout(long key, JobRecord record);

  void complete(long key, JobRecord record);

  void cancel(long key, JobRecord record);

  void disable(long key, JobRecord record);

  void throwError(long key, JobRecord updatedValue);

  void delete(long key, JobRecord record);

  /**
   * @deprecated see {@link #create(long, JobRecord)}.
   */
  @Deprecated
  void fail(long key, JobRecord updatedValue);

  /**
   * @deprecated see {@link #create(long, JobRecord)}.
   */
  @Deprecated
  void yield(long key, JobRecord updatedValue);

  /**
   * Parks a job in {@link State#WAITING_FOR_SECRET_RESOLUTION} and removes it from the activatable
   * index, so it is handed out to no worker while its secret references are resolved. Does nothing
   * unless the job is up for activation; parking a job that already waits on another reference of
   * the same activation is idempotent.
   */
  void parkForSecretResolution(long key, JobRecord record);

  /**
   * Makes a job activatable after its pending secret references have been resolved. Does nothing
   * unless the job is in {@link State#WAITING_FOR_SECRET_RESOLUTION}, because a job can be
   * reactivated by more than one resolved reference of the same activation and may be gone by then.
   * A job that carries a secret resolution incident is still waiting, so keeping it parked until
   * the incident is resolved is up to the caller.
   */
  void makeActivatableAfterSecretResolution(long key);

  /**
   * @deprecated see {@link #create(long, JobRecord)}.
   */
  @Deprecated
  void resolve(long key, JobRecord updatedValue);

  JobRecord updateJobRetries(long jobKey, int retries);

  void cleanupTimeoutsWithoutJobs();

  void cleanupBackoffsWithoutJobs();

  void updateJobDeadline(long jobKey, long newDeadline);

  void updateJobPriority(long jobKey, int newPriority);

  void migrate(long key, JobRecord record);

  void restoreBackoff();

  /**
   * Inserts a new job record and marks it {@code ACTIVATABLE}. Callers must follow up with {@link
   * #makeJobActivatableByPriority(DirectBuffer, long, String, int)}.
   */
  void insertJobRecordActivatable(long key, JobRecord record);

  /** Updates the {@code JOB} column family */
  void updateJobRecord(long key, JobRecord updatedValue);

  /** Updates the {@code JOB_STATE} column family. */
  void updateJobState(long key, State newState);

  /** Removes from the {@code JOB_DEADLINES} column family. */
  void removeJobDeadline(long key, long deadline);

  /** Inserts into the {@code JOB_ACTIVATABLE_BY_PRIORITY} column family */
  void makeJobActivatableByPriority(DirectBuffer type, long key, String tenantId, int priority);

  /**
   * Removes from both legacy {@code JOB_ACTIVATABLE} and {@code JOB_ACTIVATABLE_BY_PRIORITY} column
   * families.
   */
  void makeJobNotActivatable(long key, JobRecord record);

  /** Inserts into the {@code JOB_BACKOFF} column family. */
  void addJobBackoff(long job, long backoff);

  /** Removes from the {@code JOB_BACKOFF} column family. */
  void removeJobBackoff(long job, long backoff);

  /**
   * Idempotently associates a job with its process instance in the {@code JOBS_BY_PROCESS_INSTANCE}
   * index. Exists for callers that need to add an index entry outside job creation itself — in
   * particular {@code JobSuspendedApplier}, which backfills the entry for a job that predates the
   * index at the moment it is actually suspended. Upserts, so calling it for a job that already has
   * an entry is a safe no-op.
   */
  void indexJobByProcessInstance(long processInstanceKey, long jobKey);

  /**
   * Scans every job currently in {@link State#SUSPENDED} and calls {@link
   * #indexJobByProcessInstance(long, long)} for it.
   *
   * <p>{@code JobSuspendedApplier}'s own backfill only fires while an event is actually being
   * applied — during live processing, or while replaying a still-unsnapshotted tail of the log. On
   * broker restart, state is restored directly from the latest RocksDB snapshot and log entries at
   * or before the snapshot position are never replayed (they may even have been compacted away
   * already), so a job that was already {@code SUSPENDED} in a snapshot taken before this backfill
   * logic existed has no applier left to run for it. This method exists to reach exactly that job:
   * it is driven by a startup {@code MigrationTask} that runs against the restored snapshot before
   * any replay begins, so it sees the true current state instead of relying on an event to reapply.
   *
   * <p>Upserts, so re-running this against a job that is already indexed is a safe no-op.
   */
  void backfillProcessInstanceIndexForSuspendedJobs();
}
