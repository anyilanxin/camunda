/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.processinstance;

import io.camunda.zeebe.engine.EngineConfiguration;
import io.camunda.zeebe.engine.processing.ExcludeAuthorizationCheck;
import io.camunda.zeebe.engine.processing.bpmn.behavior.BpmnJobActivationBehavior;
import io.camunda.zeebe.engine.processing.streamprocessor.SuspensionAware;
import io.camunda.zeebe.engine.processing.streamprocessor.SuspensionAware.SuspensionBehavior;
import io.camunda.zeebe.engine.processing.streamprocessor.TypedRecordProcessor;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.StateWriter;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.TypedCommandWriter;
import io.camunda.zeebe.engine.processing.streamprocessor.writers.Writers;
import io.camunda.zeebe.engine.state.immutable.ElementInstanceState;
import io.camunda.zeebe.engine.state.immutable.ProcessingState;
import io.camunda.zeebe.engine.state.immutable.SuspensionState;
import io.camunda.zeebe.engine.state.instance.ElementInstance;
import io.camunda.zeebe.protocol.impl.record.value.processinstance.ProcessInstanceRecord;
import io.camunda.zeebe.protocol.record.intent.JobIntent;
import io.camunda.zeebe.protocol.record.intent.ProcessInstanceIntent;
import io.camunda.zeebe.stream.api.records.TypedRecord;
import java.util.HashSet;
import java.util.Set;
import org.agrona.collections.MutableInteger;
import org.jspecify.annotations.NullMarked;

/**
 * Un-parks suspended jobs one {@code RESUME_JOBS} cycle at a time, taking as many as each cycle's
 * record batch has room for — not all at once, which can exceed it, and not exactly one, which pays
 * a full element-instance walk per job (see {@link #MAX_JOBS_PER_CYCLE}) — and hands off to {@link
 * ProcessInstanceCompleteResumingProcessor} once none remain.
 *
 * <p>Publishing every resumed job unconditionally is safe: {@link
 * BpmnJobActivationBehavior#publishWork} re-checks secret references itself before pushing (see
 * {@code JobSuspensionSecretResumeTest}).
 *
 * <p>A cycle stops without appending anything if the instance is gone, its suspension marker is no
 * longer {@code RESUMING}, or its element is ending — any of those mean this cycle no longer owns
 * the resume.
 */
@ExcludeAuthorizationCheck
@NullMarked
public final class ProcessInstanceResumeJobsProcessor
    implements TypedRecordProcessor<ProcessInstanceRecord>, SuspensionAware<ProcessInstanceRecord> {

  /** Caps a cycle independently of the batch budget, bounding its walk cost even for small jobs. */
  private static final int MAX_JOBS_PER_CYCLE = 100;

  private final StateWriter stateWriter;
  private final TypedCommandWriter commandWriter;
  private final ElementInstanceState elementInstanceState;
  private final SuspensionState suspensionState;
  private final ProcessInstanceSuspensionJobBehavior suspensionJobBehavior;
  private final BpmnJobActivationBehavior jobActivationBehavior;

  public ProcessInstanceResumeJobsProcessor(
      final ProcessingState processingState,
      final Writers writers,
      final BpmnJobActivationBehavior jobActivationBehavior) {
    stateWriter = writers.state();
    commandWriter = writers.command();
    elementInstanceState = processingState.getElementInstanceState();
    suspensionState = processingState.getSuspensionState();
    suspensionJobBehavior =
        new ProcessInstanceSuspensionJobBehavior(
            elementInstanceState, processingState.getJobState(), suspensionState, stateWriter);
    this.jobActivationBehavior = jobActivationBehavior;
  }

  @Override
  public void processRecord(final TypedRecord<ProcessInstanceRecord> command) {
    final long processInstanceKey = command.getKey();
    final var elementInstance = elementInstanceState.getInstance(processInstanceKey);
    if (elementInstance == null) {
      return;
    }
    if (suspensionState.getSuspensionState(processInstanceKey) != SuspensionState.State.RESUMING) {
      return;
    }
    final var lifecycleState = elementInstance.getState();
    if (lifecycleState == ProcessInstanceIntent.ELEMENT_TERMINATING
        || lifecycleState == ProcessInstanceIntent.ELEMENT_COMPLETING) {
      return;
    }

    final var resumeValue = elementInstance.getValue();
    final int resumed = resumeJobs(elementInstance, followUpRecordsReserve(resumeValue));
    // a cycle always un-parks at least one job it finds, so reaching none means none are left
    final var nextIntent =
        resumed == 0 ? ProcessInstanceIntent.COMPLETE_RESUMING : ProcessInstanceIntent.RESUME_JOBS;
    commandWriter.appendFollowUpCommand(processInstanceKey, nextIntent, resumeValue);
  }

  /**
   * Un-parks and hands out the parked jobs this cycle's record batch has room for; returns how
   * many. Stopping short is not a failure — jobs it doesn't reach stay {@code SUSPENDED} for the
   * next cycle.
   *
   * <p>The first job found is always taken even if it alone doesn't fit remaining room, so a cycle
   * always makes progress and can't spin forever on an oversized hand-out.
   */
  private int resumeJobs(final ElementInstance processInstance, final int reserve) {
    // shared across the cycle so the workers of a job type are notified once, not once per job
    final Set<String> notifiedJobTypes = new HashSet<>();
    final var resumed = new MutableInteger(0);
    final var handOutsLength = new MutableInteger(0);
    suspensionJobBehavior.forEachParkedJob(
        processInstance,
        (jobKey, job) -> {
          // the hand-outs of one cycle share its record batch, so their lengths accumulate
          final int handOutLength = BpmnJobActivationBehavior.maxHandOutLength(job);
          if (resumed.value > 0
              && (resumed.value >= MAX_JOBS_PER_CYCLE
                  || !stateWriter.canWriteEventOfLength(
                      handOutsLength.value + handOutLength + reserve))) {
            return false;
          }
          stateWriter.appendFollowUpEvent(jobKey, JobIntent.RESUMED, job);
          resumed.value++;
          handOutsLength.value += handOutLength;
          return jobActivationBehavior.publishWork(jobKey, job, notifiedJobTypes);
        });
    return resumed.value;
  }

  /**
   * Capacity reserved for the follow-up command appended after this cycle's hand-outs, so the chain
   * keeps making progress. Covers record metadata that the measured value length excludes.
   */
  private static int followUpRecordsReserve(final ProcessInstanceRecord resumeValue) {
    return resumeValue.getLength() + EngineConfiguration.BATCH_SIZE_CALCULATION_BUFFER;
  }

  /**
   * Forces each cycle into its own record batch — otherwise a later cycle's budget check would
   * judge space already spent by earlier cycles, not its own.
   */
  @Override
  public boolean shouldProcessResultsInSeparateBatches() {
    return true;
  }

  @Override
  public SuspensionBehavior suspensionBehavior(final TypedRecord<ProcessInstanceRecord> record) {
    return SuspensionBehavior.PROCESS;
  }
}
