/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.processinstance;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.engine.processing.bpmn.behavior.BpmnJobActivationBehavior;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.StateWriter;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.TypedCommandWriter;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.Writers;
import io.camunda.zeebe.engine.state.immutable.SuspensionState;
import io.camunda.zeebe.engine.state.mutable.MutableElementInstanceState;
import io.camunda.zeebe.engine.state.mutable.MutableJobState;
import io.camunda.zeebe.engine.state.mutable.MutableProcessingState;
import io.camunda.zeebe.engine.state.mutable.MutableSuspensionState;
import io.camunda.zeebe.engine.util.MockTypedRecord;
import io.camunda.zeebe.engine.util.ProcessingStateExtension;
import io.camunda.zeebe.protocol.impl.record.RecordMetadata;
import io.camunda.zeebe.protocol.impl.record.value.job.JobRecord;
import io.camunda.zeebe.protocol.impl.record.value.processinstance.ProcessInstanceRecord;
import io.camunda.zeebe.protocol.record.intent.JobIntent;
import io.camunda.zeebe.protocol.record.intent.ProcessInstanceIntent;
import io.camunda.zeebe.protocol.record.value.BpmnElementType;
import io.camunda.zeebe.protocol.record.value.TenantOwned;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Uses real element-instance/job/suspension state (via {@link ProcessingStateExtension}), mocking
 * only the writers and {@link BpmnJobActivationBehavior} — the same split {@code
 * ProcessInstanceBufferedCommandDrainProcessorTest} uses for the sibling processor in this resume
 * chain. Batch-full and hand-out-declines-room cases still need the writer/behavior mocks to return
 * false; everything about the element and job state itself is real.
 */
@ExtendWith(ProcessingStateExtension.class)
public final class ProcessInstanceResumeJobsProcessorTest {

  private static final long PROCESS_INSTANCE_KEY = 100L;
  private static final long CHILD_ELEMENT_KEY = 101L;
  private static final long JOB_KEY = 200L;
  private static final long CHILD_JOB_KEY = 201L;

  private MutableProcessingState processingState;

  private MutableElementInstanceState elementInstanceState;
  private MutableJobState jobState;
  private MutableSuspensionState suspensionState;
  private StateWriter stateWriter;
  private TypedCommandWriter commandWriter;
  private BpmnJobActivationBehavior jobActivationBehavior;
  private ProcessInstanceResumeJobsProcessor processor;

  @BeforeEach
  void setUp() {
    elementInstanceState = processingState.getElementInstanceState();
    jobState = processingState.getJobState();
    suspensionState = processingState.getSuspensionState();
    stateWriter = mock(StateWriter.class);
    commandWriter = mock(TypedCommandWriter.class);
    jobActivationBehavior = mock(BpmnJobActivationBehavior.class);
    // room in the batch and a hand-out that takes the job, so a cycle is bounded by the parked
    // jobs it finds rather than by its budget unless a test says otherwise
    when(stateWriter.canWriteEventOfLength(anyInt())).thenReturn(true);
    when(jobActivationBehavior.publishWork(anyLong(), any(), any())).thenReturn(true);

    final var writers = mock(Writers.class);
    when(writers.state()).thenReturn(stateWriter);
    when(writers.command()).thenReturn(commandWriter);

    processor =
        new ProcessInstanceResumeJobsProcessor(processingState, writers, jobActivationBehavior);

    // the cycle owns the resume by default: marker still RESUMING, as it is throughout a resume
    // that nothing else interferes with
    suspensionState.setSuspensionState(PROCESS_INSTANCE_KEY, SuspensionState.State.RESUMING);
  }

  @Test
  void shouldAppendCompleteResumingWhenNoParkedJobsRemain() {
    // given - the instance has no job at all, so there is nothing left to un-park
    rootInstance(ProcessInstanceIntent.ELEMENT_ACTIVATED);

    // when
    processor.processRecord(resumeJobsCommand());

    // then
    verify(commandWriter)
        .appendFollowUpCommand(
            eq(PROCESS_INSTANCE_KEY),
            eq(ProcessInstanceIntent.COMPLETE_RESUMING),
            any(ProcessInstanceRecord.class));
    verify(commandWriter, never())
        .appendFollowUpCommand(anyLong(), eq(ProcessInstanceIntent.RESUME_JOBS), any());
    verify(jobActivationBehavior, never()).publishWork(anyLong(), any(), any());
  }

  @Test
  void shouldResumeOneParkedJobAndAppendNextResumeJobs() {
    // given - the instance still has one job parked from suspension
    rootInstance(ProcessInstanceIntent.ELEMENT_ACTIVATED);
    parkJob(PROCESS_INSTANCE_KEY, JOB_KEY);

    // when
    processor.processRecord(resumeJobsCommand());

    // then - the job is un-parked and pushed/notified, and the loop continues instead of handing
    // off to COMPLETE_RESUMING in this same cycle
    verify(stateWriter).appendFollowUpEvent(eq(JOB_KEY), eq(JobIntent.RESUMED), any());
    verify(jobActivationBehavior).publishWork(eq(JOB_KEY), any(), any());
    verify(commandWriter)
        .appendFollowUpCommand(
            eq(PROCESS_INSTANCE_KEY),
            eq(ProcessInstanceIntent.RESUME_JOBS),
            any(ProcessInstanceRecord.class));
    verify(commandWriter, never())
        .appendFollowUpCommand(anyLong(), eq(ProcessInstanceIntent.COMPLETE_RESUMING), any());
  }

  @Test
  void shouldResumeSeveralParkedJobsInOneCycle() {
    // given - two parked jobs on two element instances of the same instance, and a batch with room
    // for both
    seedTwoParkedJobs();

    // when
    processor.processRecord(resumeJobsCommand());

    // then - one cycle un-parks and hands out both, rather than taking a cycle per job
    verify(stateWriter).appendFollowUpEvent(eq(JOB_KEY), eq(JobIntent.RESUMED), any());
    verify(stateWriter).appendFollowUpEvent(eq(CHILD_JOB_KEY), eq(JobIntent.RESUMED), any());
    verify(jobActivationBehavior, times(2)).publishWork(anyLong(), any(), any());
    verify(commandWriter)
        .appendFollowUpCommand(
            eq(PROCESS_INSTANCE_KEY),
            eq(ProcessInstanceIntent.RESUME_JOBS),
            any(ProcessInstanceRecord.class));
  }

  @Test
  void shouldStopCycleWhenBatchHasNoRoomForTheNextJob() {
    // given - two parked jobs, but a batch that reports it cannot hold another hand-out
    seedTwoParkedJobs();
    when(stateWriter.canWriteEventOfLength(anyInt())).thenReturn(false);

    // when
    processor.processRecord(resumeJobsCommand());

    // then - the first job is taken regardless, so the cycle makes progress and the chain
    // continues; the second is left parked for the next cycle
    verify(stateWriter).appendFollowUpEvent(anyLong(), eq(JobIntent.RESUMED), any());
    verify(jobActivationBehavior).publishWork(anyLong(), any(), any());
    verify(commandWriter)
        .appendFollowUpCommand(
            eq(PROCESS_INSTANCE_KEY),
            eq(ProcessInstanceIntent.RESUME_JOBS),
            any(ProcessInstanceRecord.class));
    verify(commandWriter, never())
        .appendFollowUpCommand(anyLong(), eq(ProcessInstanceIntent.COMPLETE_RESUMING), any());
  }

  @Test
  void shouldStopCycleWhenHandOutReportsBatchIsFull() {
    // given - two parked jobs, and a hand-out that reports the batch ran out of room on the first
    seedTwoParkedJobs();
    when(jobActivationBehavior.publishWork(anyLong(), any(), any())).thenReturn(false);

    // when
    processor.processRecord(resumeJobsCommand());

    // then - the cycle stops at that job rather than appending a hand-out that would not fit, and
    // the chain continues so the job it did not reach is found again
    verify(jobActivationBehavior).publishWork(anyLong(), any(), any());
    verify(commandWriter)
        .appendFollowUpCommand(
            eq(PROCESS_INSTANCE_KEY),
            eq(ProcessInstanceIntent.RESUME_JOBS),
            any(ProcessInstanceRecord.class));
    verify(commandWriter, never())
        .appendFollowUpCommand(anyLong(), eq(ProcessInstanceIntent.COMPLETE_RESUMING), any());
  }

  @Test
  void shouldStopWhenInstanceCancelledMidResume() {
    // given - no element instance seeded; getInstance returns null

    // when
    processor.processRecord(resumeJobsCommand());

    // then - neither a job nor COMPLETE_RESUMING is appended for a gone instance
    verify(stateWriter, never()).appendFollowUpEvent(anyLong(), any(), any());
    verify(commandWriter, never()).appendFollowUpCommand(anyLong(), any(), any());
    verify(jobActivationBehavior, never()).publishWork(anyLong(), any(), any());
  }

  @Test
  void shouldStopWhenSuspensionMarkerNoLongerResuming() {
    // given - a concurrent resume chain already finalized (marker cleared) or restarted a fresh
    // one, and a later suspend re-parked the job before this stale cycle got to run
    rootInstance(ProcessInstanceIntent.ELEMENT_ACTIVATED);
    parkJob(PROCESS_INSTANCE_KEY, JOB_KEY);
    suspensionState.setSuspensionState(PROCESS_INSTANCE_KEY, SuspensionState.State.SUSPENDED);

    // when
    processor.processRecord(resumeJobsCommand());

    // then - this stale cycle stops instead of un-parking a job the resume it belonged to no
    // longer owns
    verify(stateWriter, never()).appendFollowUpEvent(anyLong(), any(), any());
    verify(commandWriter, never()).appendFollowUpCommand(anyLong(), any(), any());
    verify(jobActivationBehavior, never()).publishWork(anyLong(), any(), any());
  }

  @Test
  void shouldStopWhenInstanceIsTerminating() {
    // given - a cancel landed between two RESUME_JOBS cycles; the root is still present but ending
    rootInstance(ProcessInstanceIntent.ELEMENT_TERMINATING);

    // when
    processor.processRecord(resumeJobsCommand());

    // then - the cycle stops instead of handing a worker a job the termination is about to cancel
    verify(stateWriter, never()).appendFollowUpEvent(anyLong(), any(), any());
    verify(commandWriter, never()).appendFollowUpCommand(anyLong(), any(), any());
    verify(jobActivationBehavior, never()).publishWork(anyLong(), any(), any());
  }

  /**
   * Seeds a root element instance holding {@code JOB_KEY} and a child holding {@code
   * CHILD_JOB_KEY}.
   */
  private void seedTwoParkedJobs() {
    rootInstance(ProcessInstanceIntent.ELEMENT_ACTIVATED);
    childInstance(CHILD_ELEMENT_KEY);
    parkJob(PROCESS_INSTANCE_KEY, JOB_KEY);
    parkJob(CHILD_ELEMENT_KEY, CHILD_JOB_KEY);
  }

  private void rootInstance(final ProcessInstanceIntent state) {
    final var record = processInstanceRecord(PROCESS_INSTANCE_KEY);
    elementInstanceState.newInstance(PROCESS_INSTANCE_KEY, record, state);
  }

  private void childInstance(final long elementKey) {
    final var parent = elementInstanceState.getInstance(PROCESS_INSTANCE_KEY);
    final var record = processInstanceRecord(PROCESS_INSTANCE_KEY);
    elementInstanceState.newInstance(
        parent, elementKey, record, ProcessInstanceIntent.ELEMENT_ACTIVATED);
  }

  /** Attaches a job to the given element and parks it, as if it had already been suspended. */
  private void parkJob(final long elementKey, final long jobKey) {
    final var jobRecord =
        new JobRecord()
            .setType("test")
            .setProcessInstanceKey(PROCESS_INSTANCE_KEY)
            .setRetries(3)
            .setPriority(50)
            .setTenantId(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
    jobState.insertJobRecordActivatable(jobKey, jobRecord);
    jobState.makeJobActivatableByPriority(
        jobRecord.getTypeBuffer(), jobKey, jobRecord.getTenantId(), jobRecord.getPriority());
    jobState.updateJobState(
        jobKey, io.camunda.zeebe.engine.state.immutable.JobState.State.SUSPENDED);
    jobState.makeJobNotActivatable(jobKey, jobRecord);
    elementInstanceState.updateInstance(elementKey, ei -> ei.setJobKey(jobKey));
  }

  private ProcessInstanceRecord processInstanceRecord(final long processInstanceKey) {
    return new ProcessInstanceRecord()
        .setElementId("process")
        .setBpmnProcessId("process")
        .setProcessInstanceKey(processInstanceKey)
        .setFlowScopeKey(-1L)
        .setVersion(1)
        .setProcessDefinitionKey(1L)
        .setBpmnElementType(BpmnElementType.PROCESS);
  }

  private MockTypedRecord<ProcessInstanceRecord> resumeJobsCommand() {
    return new MockTypedRecord<>(
        PROCESS_INSTANCE_KEY,
        new RecordMetadata(),
        new ProcessInstanceRecord().setProcessInstanceKey(PROCESS_INSTANCE_KEY));
  }
}
