/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.state.migration;

/**
 * Backfills the {@code JOBS_BY_PROCESS_INSTANCE} index for a job that was already {@code SUSPENDED}
 * in a RocksDB snapshot taken before this backfill logic existed.
 *
 * <p>{@code JobSuspendedApplier} backfills the same index, but only while it is actually running to
 * process a {@code Job.SUSPENDED} event — live processing, or replay of a still-unsnapshotted log
 * tail. On broker restart, state is restored directly from the snapshot (no appliers run for that),
 * and log replay only ever processes entries strictly after the snapshot position, so a job that
 * was already {@code SUSPENDED} at snapshot time has no applier left to run for it. Running here,
 * before any replay begins, reaches that job by scanning the restored state directly instead of
 * waiting for an event to reapply.
 */
public class JobsByProcessInstanceBackfillMigration implements MigrationTask {

  @Override
  public String getIdentifier() {
    return getClass().getSimpleName();
  }

  @Override
  public boolean needsToRun(final MigrationTaskContext context) {
    // Always run: there is no cheaper way to tell whether any SUSPENDED job is still missing its
    // JOBS_BY_PROCESS_INSTANCE entry than to scan every SUSPENDED job, which is the backfill
    // itself.
    // The backfill call is an upsert, so re-running it against an already-indexed job is a safe
    // no-op.
    return true;
  }

  @Override
  public void runMigration(final MutableMigrationTaskContext context) {
    context.processingState().getJobState().backfillProcessInstanceIndexForSuspendedJobs();
  }
}
