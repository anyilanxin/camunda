/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.state.migration;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.zeebe.db.ColumnFamily;
import io.camunda.zeebe.db.TransactionContext;
import io.camunda.zeebe.db.ZeebeDb;
import io.camunda.zeebe.db.impl.DbCompositeKey;
import io.camunda.zeebe.db.impl.DbForeignKey;
import io.camunda.zeebe.db.impl.DbLong;
import io.camunda.zeebe.db.impl.DbNil;
import io.camunda.zeebe.engine.state.immutable.JobState.State;
import io.camunda.zeebe.engine.state.mutable.MutableJobState;
import io.camunda.zeebe.engine.state.mutable.MutableProcessingState;
import io.camunda.zeebe.engine.util.ProcessingStateExtension;
import io.camunda.zeebe.protocol.ZbColumnFamilies;
import io.camunda.zeebe.protocol.impl.record.value.job.JobRecord;
import io.camunda.zeebe.protocol.record.value.TenantOwned;
import io.camunda.zeebe.stream.impl.ClusterContextImpl;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ProcessingStateExtension.class)
public class JobsByProcessInstanceBackfillMigrationTest {

  private final JobsByProcessInstanceBackfillMigration migration =
      new JobsByProcessInstanceBackfillMigration();

  /** Injected by {@link ProcessingStateExtension} */
  private MutableProcessingState processingState;

  /**
   * Injected by {@link ProcessingStateExtension}; used only to seed/inspect a pre-8.10-style job.
   */
  private ZeebeDb<ZbColumnFamilies> zeebeDb;

  /**
   * Injected by {@link ProcessingStateExtension}; used only to seed/inspect a pre-8.10-style job.
   */
  private TransactionContext transactionContext;

  private MutableJobState jobState;
  private MigrationTaskContextImpl context;

  // Raw view onto the same JOBS_BY_PROCESS_INSTANCE column family DbJobState writes, built from
  // this test's own key wrappers (DbJobState's are private). Used to delete an entry directly,
  // simulating a job that was already SUSPENDED in a snapshot taken before this backfill
  // migration (or JobSuspendedApplier's own backfill) existed.
  private DbLong indexProcessInstanceKey;
  private DbLong indexJobKey;
  private DbCompositeKey<DbLong, DbForeignKey<DbLong>> indexProcessInstanceJobKey;
  private ColumnFamily<DbCompositeKey<DbLong, DbForeignKey<DbLong>>, DbNil>
      jobsByProcessInstanceColumnFamily;

  @BeforeEach
  void setup() {
    jobState = processingState.getJobState();
    context = new MigrationTaskContextImpl(new ClusterContextImpl(1), processingState);

    indexProcessInstanceKey = new DbLong();
    indexJobKey = new DbLong();
    final var fkJob = new DbForeignKey<>(indexJobKey, ZbColumnFamilies.JOBS);
    indexProcessInstanceJobKey = new DbCompositeKey<>(indexProcessInstanceKey, fkJob);
    jobsByProcessInstanceColumnFamily =
        zeebeDb.createColumnFamily(
            ZbColumnFamilies.JOBS_BY_PROCESS_INSTANCE,
            transactionContext,
            indexProcessInstanceJobKey,
            DbNil.INSTANCE);
  }

  @Test
  void needsToRunShouldAlwaysReturnTrue() {
    // there is no cheap way to tell whether any SUSPENDED job is still missing its index entry
    // without scanning every SUSPENDED job, which is the backfill itself
    assertThat(migration.needsToRun(context)).isTrue();
  }

  @Test
  void shouldBackfillIndexEntryForSuspendedJobThatPredatesTheIndex() {
    // given - simulates a job already SUSPENDED in a snapshot taken before this backfill logic
    // existed: created and suspended normally (so it goes through the creation-time index hook),
    // then its index entry is deleted directly, reproducing "this job is SUSPENDED but has no
    // index entry" without needing a second, index-bypassing creation path.
    final long jobKey = 1L;
    final long processInstanceKey = 100L;
    final var record = jobRecord(processInstanceKey);
    createActivatableJob(jobKey, record);
    jobState.updateJobState(jobKey, State.SUSPENDED);
    deleteIndexEntryDirectly(processInstanceKey, jobKey);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isFalse();

    // when
    migration.runMigration(context);

    // then
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();
  }

  @Test
  void shouldLeaveAlreadyIndexedSuspendedJobUnaffected() {
    // given - a job already indexed (created 8.10+, or already backfilled by a previous run of
    // this migration or by JobSuspendedApplier) must survive a re-run without error or
    // duplication; the underlying write is an upsert, so this must be a safe no-op.
    final long jobKey = 2L;
    final long processInstanceKey = 200L;
    final var record = jobRecord(processInstanceKey);
    createActivatableJob(jobKey, record);
    jobState.updateJobState(jobKey, State.SUSPENDED);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();

    // when
    migration.runMigration(context);

    // then
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();
  }

  @Test
  void shouldNotIndexNonSuspendedJobThatHasNoEntry() {
    // given - this migration only targets currently-SUSPENDED jobs; an ACTIVATABLE job that
    // predates the index (and so has no entry of its own) is out of its narrower, honest
    // completeness guarantee and must be left alone.
    final long jobKey = 3L;
    final long processInstanceKey = 300L;
    final var record = jobRecord(processInstanceKey);
    createActivatableJob(jobKey, record);
    deleteIndexEntryDirectly(processInstanceKey, jobKey);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isFalse();

    // when
    migration.runMigration(context);

    // then
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isFalse();
  }

  private void createActivatableJob(final long jobKey, final JobRecord record) {
    jobState.insertJobRecordActivatable(jobKey, record);
    jobState.makeJobActivatableByPriority(
        record.getTypeBuffer(), jobKey, record.getTenantId(), record.getPriority());
  }

  private void deleteIndexEntryDirectly(final long processInstanceKey, final long jobKey) {
    indexProcessInstanceKey.wrapLong(processInstanceKey);
    indexJobKey.wrapLong(jobKey);
    jobsByProcessInstanceColumnFamily.deleteExisting(indexProcessInstanceJobKey);
  }

  private boolean isIndexedUnderProcessInstance(final long processInstanceKey, final long jobKey) {
    final List<Long> foundJobKeys = new ArrayList<>();
    jobState.visitJobsOfProcessInstance(
        processInstanceKey,
        -1L,
        visitedJobKey -> {
          foundJobKeys.add(visitedJobKey);
          return true;
        });
    return foundJobKeys.contains(jobKey);
  }

  private static JobRecord jobRecord(final long processInstanceKey) {
    return new JobRecord()
        .setType("type")
        .setRetries(3)
        .setPriority(50)
        .setDeadline(256L)
        .setProcessInstanceKey(processInstanceKey)
        .setTenantId(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  }
}
