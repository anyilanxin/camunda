/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.state.appliers;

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
import io.camunda.zeebe.util.buffer.BufferUtil;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ProcessingStateExtension.class)
public class JobSuspendedApplierTest {

  /** Injected by {@link ProcessingStateExtension} */
  private MutableProcessingState processingState;

  /** Injected by {@link ProcessingStateExtension}; used only to seed a pre-8.10-style job. */
  private ZeebeDb<ZbColumnFamilies> zeebeDb;

  /** Injected by {@link ProcessingStateExtension}; used only to seed a pre-8.10-style job. */
  private TransactionContext transactionContext;

  private MutableJobState jobState;
  private JobSuspendedApplier applier;

  // Raw view onto the same JOBS_BY_PROCESS_INSTANCE column family DbJobState writes, built from
  // this test's own key wrappers (DbJobState's are private). Used only to delete an entry
  // directly, simulating a pre-8.10 job that was created before the index existed.
  private DbLong indexProcessInstanceKey;
  private DbLong indexJobKey;
  private DbCompositeKey<DbLong, DbForeignKey<DbLong>> indexProcessInstanceJobKey;
  private ColumnFamily<DbCompositeKey<DbLong, DbForeignKey<DbLong>>, DbNil>
      jobsByProcessInstanceColumnFamily;

  @BeforeEach
  public void setup() {
    jobState = processingState.getJobState();
    applier = new JobSuspendedApplier(processingState);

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
  void shouldParkActivatableJob() {
    // given
    final long jobKey = 1L;
    final var record = jobRecord();
    createActivatableJob(jobKey, record);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isServedAsActivatable(jobKey)).isFalse();
  }

  @Test
  void shouldLeaveActivatedJobAlone() {
    // given
    final long jobKey = 2L;
    final var record = jobRecord();
    createActivatableJob(jobKey, record);
    jobState.activate(jobKey, record);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.ACTIVATED);
  }

  @Test
  void shouldLeaveAlreadyParkedJobAlone() {
    // given
    final long jobKey = 3L;
    final var record = jobRecord();
    createActivatableJob(jobKey, record);
    applier.applyState(jobKey, record);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isServedAsActivatable(jobKey)).isFalse();
  }

  @Test
  void shouldOverrideJobWaitingForSecretResolution() {
    // given - suspension must win over secret-waiting so a later secret reactivation cannot
    // re-insert the job while the process instance is still suspended
    final long jobKey = 4L;
    final var record = jobRecord();
    createActivatableJob(jobKey, record);
    jobState.parkForSecretResolution(jobKey, record);
    assertThat(jobState.getState(jobKey)).isEqualTo(State.WAITING_FOR_SECRET_RESOLUTION);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isServedAsActivatable(jobKey)).isFalse();
  }

  @Test
  void shouldLeaveFailedJobAlone() {
    // given
    final long jobKey = 5L;
    final var record = jobRecord().setRetries(0);
    createActivatableJob(jobKey, record);
    jobState.activate(jobKey, record);
    jobState.updateJobState(jobKey, State.FAILED);
    jobState.makeJobNotActivatable(jobKey, record);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.FAILED);
  }

  @Test
  void shouldLeaveErrorThrownJobAlone() {
    // given
    final long jobKey = 6L;
    final var record = jobRecord();
    createActivatableJob(jobKey, record);
    jobState.activate(jobKey, record);
    jobState.throwError(jobKey, record);

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.ERROR_THROWN);
  }

  @Test
  void shouldRemoveIndexEntryUsingStoredJobWhenEventRecordDiffers() {
    // given - index key is type/tenant/priority of the stored job; a mismatched event value must
    // not leave a ghost activatable entry behind
    final long jobKey = 7L;
    final var stored = jobRecord().setPriority(50);
    createActivatableJob(jobKey, stored);
    final var mismatchedEvent = jobRecord().setPriority(1);

    // when
    applier.applyState(jobKey, mismatchedEvent);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isServedAsActivatable(jobKey)).isFalse();
  }

  @Test
  void shouldKeepProcessInstanceIndexEntryWhenNormalJobIsSuspended() {
    // given - a job created through insertJobRecordActivatable already gets an index entry from
    // the creation-time hook (Task 1). Suspending it calls the new backfill too; this confirms
    // that call is a safe, non-corrupting no-op in the already-indexed case.
    final long jobKey = 8L;
    final long processInstanceKey = 800L;
    final var record = jobRecord().setProcessInstanceKey(processInstanceKey);
    createActivatableJob(jobKey, record);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();
  }

  @Test
  void shouldBackfillProcessInstanceIndexEntryForJobThatPredatesTheIndex() {
    // given - simulates a pre-8.10 job: created normally (so it goes through the creation-time
    // index hook), then its index entry is deleted directly through a raw view of the same
    // column family, to reproduce "this job has no index entry" without needing a second,
    // index-bypassing creation path (MutableJobState has none: every ACTIVATABLE-creating method,
    // including the deprecated legacy create(), routes through DbJobState#createJobRecord, which
    // always writes the index).
    final long jobKey = 9L;
    final long processInstanceKey = 900L;
    final var record = jobRecord().setProcessInstanceKey(processInstanceKey);
    createActivatableJob(jobKey, record);
    deleteIndexEntryDirectly(processInstanceKey, jobKey);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isFalse();

    // when
    applier.applyState(jobKey, record);

    // then
    assertThat(jobState.getState(jobKey)).isEqualTo(State.SUSPENDED);
    assertThat(isIndexedUnderProcessInstance(processInstanceKey, jobKey)).isTrue();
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

  private static JobRecord jobRecord() {
    return new JobRecord()
        .setType("type")
        .setRetries(3)
        .setPriority(50)
        .setDeadline(256L)
        .setTenantId(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  }

  private boolean isServedAsActivatable(final long key) {
    final var found = new boolean[] {false};
    jobState.forEachActivatableJobs(
        BufferUtil.wrapString("type"),
        List.of(TenantOwned.DEFAULT_TENANT_IDENTIFIER),
        (jobKey, job) -> {
          if (jobKey == key) {
            found[0] = true;
          }
          return true;
        });
    return found[0];
  }
}
