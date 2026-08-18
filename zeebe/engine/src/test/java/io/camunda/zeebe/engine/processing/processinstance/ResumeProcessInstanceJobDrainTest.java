/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.processinstance;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.zeebe.engine.util.EngineRule;
import io.camunda.zeebe.model.bpmn.Bpmn;
import io.camunda.zeebe.model.bpmn.BpmnModelInstance;
import io.camunda.zeebe.protocol.record.Record;
import io.camunda.zeebe.protocol.record.ValueType;
import io.camunda.zeebe.protocol.record.intent.JobIntent;
import io.camunda.zeebe.protocol.record.intent.ProcessInstanceIntent;
import io.camunda.zeebe.protocol.record.value.JobBatchRecordValue;
import io.camunda.zeebe.protocol.record.value.ProcessInstanceRecordValue;
import io.camunda.zeebe.test.util.Strings;
import io.camunda.zeebe.test.util.record.RecordingExporter;
import io.camunda.zeebe.test.util.record.RecordingExporterTestWatcher;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestWatcher;

/**
 * Covers resuming the parked jobs of an instance via the {@code RESUME_JOBS} loop in {@link
 * ProcessInstanceResumeJobsProcessor}, instead of writing every job's {@code Job.RESUMED} (and, for
 * a stream-activatable job, its {@code JobBatch.ACTIVATED}) into the single batch that finishes the
 * drain. What bounds a cycle is the record batch it writes into, so an instance whose parked jobs
 * fit one batch resumes in one cycle while a larger one is split across as many as it needs.
 */
public final class ResumeProcessInstanceJobDrainTest {

  @ClassRule public static final EngineRule ENGINE = EngineRule.singlePartition();

  private static final int JOB_COUNT = 5;

  @Rule public final TestWatcher watcher = new RecordingExporterTestWatcher();

  @Test
  public void shouldResumeEveryParkedJobBoundedByTheRecordBatch() {
    // given
    final String jobType = Strings.newRandomValidBpmnId();
    final String processId = Strings.newRandomValidBpmnId();
    deploy(processId, jobType);
    final long processInstanceKey = start(processId, JOB_COUNT);
    final var jobKeys = createdJobKeys(processInstanceKey, JOB_COUNT);
    ENGINE.processInstance().withInstanceKey(processInstanceKey).suspend();
    assertThat(ENGINE.jobs().withType(jobType).activate().getValue().getJobKeys()).isEmpty();

    // when
    ENGINE.processInstance().withInstanceKey(processInstanceKey).resume();

    // then - every parked job is un-parked
    final var resumedJobKeys =
        RecordingExporter.jobRecords(JobIntent.RESUMED)
            .withProcessInstanceKey(processInstanceKey)
            .limit(JOB_COUNT)
            .map(Record::getKey)
            .toList();
    assertThat(resumedJobKeys).containsExactlyInAnyOrderElementsOf(jobKeys);

    // jobs this small all fit one cycle's record batch, so resume takes that cycle plus a final one
    // that finds none left and hands off to COMPLETE_RESUMING - not a cycle per job
    assertThat(resumeJobsCyclesUntilResumed(processInstanceKey)).isEqualTo(2);

    // every RESUMED job is handed out again with the priority it had before suspend
    final Record<JobBatchRecordValue> batch =
        ENGINE.jobs().withType(jobType).withMaxJobsToActivate(JOB_COUNT).activate();
    assertThat(batch.getValue().getJobKeys()).containsExactlyInAnyOrderElementsOf(jobKeys);
    assertThat(batch.getValue().getJobs())
        .allSatisfy(job -> assertThat(job.getPriority()).isEqualTo(42));
  }

  @Test
  public void shouldResumeAcrossMultipleCyclesFromThePersistedCursor() {
    // given - more parked jobs than one cycle un-parks (MAX_JOBS_PER_CYCLE = 100), so the resume
    // must span cycles: each cycle after the first seeks the JOBS_BY_PROCESS_INSTANCE index from
    // the cursor persisted on the suspension marker by the previous cycle's Job.RESUMED appliers
    final int jobCount = 150;
    final String jobType = Strings.newRandomValidBpmnId();
    final String processId = Strings.newRandomValidBpmnId();
    deploy(processId, jobType);
    final long processInstanceKey = start(processId, jobCount);
    final var jobKeys = createdJobKeys(processInstanceKey, jobCount);
    ENGINE.processInstance().withInstanceKey(processInstanceKey).suspend();
    assertThat(ENGINE.jobs().withType(jobType).activate().getValue().getJobKeys()).isEmpty();

    // when
    ENGINE.processInstance().withInstanceKey(processInstanceKey).resume();

    // then - every parked job is un-parked exactly once: the cursor lets each cycle continue past
    // what the last resumed without re-visiting it (no duplicates) or skipping past it (none
    // stranded)
    final var resumedJobKeys =
        RecordingExporter.jobRecords(JobIntent.RESUMED)
            .withProcessInstanceKey(processInstanceKey)
            .limit(jobCount)
            .map(Record::getKey)
            .toList();
    assertThat(resumedJobKeys).containsExactlyInAnyOrderElementsOf(jobKeys).doesNotHaveDuplicates();

    // the un-parking genuinely took more than one working cycle, so the cursor round-trip through
    // the suspension marker was exercised rather than everything fitting a single cycle
    assertThat(resumeJobsCyclesUntilResumed(processInstanceKey)).isGreaterThan(2);

    // every RESUMED job is handed out again
    assertThat(
            ENGINE
                .jobs()
                .withType(jobType)
                .withMaxJobsToActivate(jobCount)
                .activate()
                .getValue()
                .getJobKeys())
        .containsExactlyInAnyOrderElementsOf(jobKeys);
  }

  @Test
  public void shouldNotResumeParkedJobOfAnotherSuspendedInstance() {
    // given - two instances of the same process; only one is resumed
    final String jobType = Strings.newRandomValidBpmnId();
    final String processId = Strings.newRandomValidBpmnId();
    deploy(processId, jobType);
    final long resumedInstanceKey = start(processId, 1);
    final long resumedJobKey = createdJobKeys(resumedInstanceKey, 1).getFirst();
    final long otherInstanceKey = start(processId, 1);
    createdJobKeys(otherInstanceKey, 1);
    ENGINE.processInstance().withInstanceKey(resumedInstanceKey).suspend();
    ENGINE.processInstance().withInstanceKey(otherInstanceKey).suspend();

    // when
    ENGINE.processInstance().withInstanceKey(resumedInstanceKey).resume();

    // then - only the resumed instance's job is un-parked and handed out again; the other
    // instance's job stays parked, so it does not appear in this activation
    assertThat(
            RecordingExporter.jobRecords(JobIntent.RESUMED).withRecordKey(resumedJobKey).exists())
        .isTrue();
    assertThat(ENGINE.jobs().withType(jobType).activate().getValue().getJobKeys())
        .containsExactly(resumedJobKey);
  }

  /**
   * Counts the {@code RESUME_JOBS} cycles the resume of this instance took, bounded by the {@code
   * ProcessInstance.RESUMED} that ends the chain so the count is of a finished resume.
   */
  private static long resumeJobsCyclesUntilResumed(final long processInstanceKey) {
    final var resumed =
        RecordingExporter.processInstanceRecords(ProcessInstanceIntent.RESUMED)
            .withProcessInstanceKey(processInstanceKey)
            .getFirst();
    return RecordingExporter.records()
        .limit(r -> r.getPosition() >= resumed.getPosition())
        .withValueType(ValueType.PROCESS_INSTANCE)
        .filter(r -> r.getIntent() == ProcessInstanceIntent.RESUME_JOBS)
        .filter(
            r ->
                ((ProcessInstanceRecordValue) r.getValue()).getProcessInstanceKey()
                    == processInstanceKey)
        .count();
  }

  private static void deploy(final String processId, final String jobType) {
    ENGINE.deployment().withXmlResource(parallelMultiInstanceProcess(processId, jobType)).deploy();
  }

  private static long start(final String processId, final int jobCount) {
    return ENGINE
        .processInstance()
        .ofBpmnProcessId(processId)
        .withVariable("items", IntStream.range(0, jobCount).boxed().toList())
        .create();
  }

  private static BpmnModelInstance parallelMultiInstanceProcess(
      final String processId, final String jobType) {
    return Bpmn.createExecutableProcess(processId)
        .startEvent()
        .serviceTask(
            "task",
            t ->
                t.zeebeJobType(jobType)
                    .zeebeJobPriority("42")
                    .multiInstance(
                        m -> m.zeebeInputCollectionExpression("items").zeebeInputElement("item")))
        .endEvent()
        .done();
  }

  private static List<Long> createdJobKeys(final long processInstanceKey, final int jobCount) {
    return RecordingExporter.jobRecords(JobIntent.CREATED)
        .withProcessInstanceKey(processInstanceKey)
        .limit(jobCount)
        .map(Record::getKey)
        .toList();
  }
}
