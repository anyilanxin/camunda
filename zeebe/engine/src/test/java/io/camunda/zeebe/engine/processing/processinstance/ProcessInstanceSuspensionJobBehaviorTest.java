/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.processinstance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.engine.processing.streamprocessor.writers.StateWriter;
import io.camunda.zeebe.engine.state.immutable.ElementInstanceState;
import io.camunda.zeebe.engine.state.immutable.JobState;
import io.camunda.zeebe.engine.state.immutable.JobState.State;
import io.camunda.zeebe.engine.state.immutable.SuspensionState;
import io.camunda.zeebe.engine.state.instance.ElementInstance;
import io.camunda.zeebe.protocol.impl.record.value.job.JobRecord;
import io.camunda.zeebe.protocol.impl.record.value.processinstance.ProcessInstanceRecord;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongPredicate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ProcessInstanceSuspensionJobBehavior#forEachParkedJob}, which seeks the
 * {@code JOBS_BY_PROCESS_INSTANCE} index from the resume cursor instead of walking the
 * element-instance tree. {@code suspendJobs} is covered by the tree-walk suspend regression suite
 * ({@code JobSuspensionHandoutTest} and friends) and is not duplicated here.
 */
public final class ProcessInstanceSuspensionJobBehaviorTest {

  private static final long PROCESS_INSTANCE_KEY = 100L;

  private JobState jobState;
  private SuspensionState suspensionState;
  private ProcessInstanceSuspensionJobBehavior behavior;

  @BeforeEach
  void setUp() {
    final var elementInstanceState = mock(ElementInstanceState.class);
    jobState = mock(JobState.class);
    suspensionState = mock(SuspensionState.class);
    final var stateWriter = mock(StateWriter.class);
    behavior =
        new ProcessInstanceSuspensionJobBehavior(
            elementInstanceState, jobState, suspensionState, stateWriter);
  }

  @Test
  void shouldSeekTheIndexFromTheResumeCursor() {
    // given - a resume cursor left by a previous cycle
    when(suspensionState.getLastResumedJobKey(PROCESS_INSTANCE_KEY)).thenReturn(42L);

    // when
    behavior.forEachParkedJob(processInstanceElement(), (jobKey, job) -> true);

    // then - the cursor is read for this instance and passed straight through as the seek position
    verify(suspensionState).getLastResumedJobKey(PROCESS_INSTANCE_KEY);
    verify(jobState).visitJobsOfProcessInstance(eq(PROCESS_INSTANCE_KEY), eq(42L), any());
  }

  @Test
  void shouldNotVisitAnIndexEntryThatIsNoLongerSuspended() {
    // given - the scan finds an index entry that is no longer parked (already resumed, or never
    // suspended in the first place)
    when(suspensionState.getLastResumedJobKey(PROCESS_INSTANCE_KEY)).thenReturn(-1L);
    when(jobState.getState(1L)).thenReturn(State.ACTIVATABLE);
    mockIndexScan(1L);

    // when
    final var visited = collectVisitedJobs();

    // then - the visitor is never called for the non-SUSPENDED entry
    assertThat(visited).isEmpty();
  }

  @Test
  void shouldNotVisitASuspendedJobWithNoStoredRecord() {
    // given - the entry is still SUSPENDED but its job record is missing (a corrupted/gone entry)
    when(suspensionState.getLastResumedJobKey(PROCESS_INSTANCE_KEY)).thenReturn(-1L);
    when(jobState.getState(1L)).thenReturn(State.SUSPENDED);
    when(jobState.getJob(1L)).thenReturn(null);
    mockIndexScan(1L);

    // when
    final var visited = collectVisitedJobs();

    // then - skipped defensively rather than handed a null record
    assertThat(visited).isEmpty();
  }

  @Test
  void shouldVisitASuspendedJobWithAStoredRecord() {
    // given
    final var jobRecord = new JobRecord();
    when(suspensionState.getLastResumedJobKey(PROCESS_INSTANCE_KEY)).thenReturn(-1L);
    when(jobState.getState(1L)).thenReturn(State.SUSPENDED);
    when(jobState.getJob(1L)).thenReturn(jobRecord);
    mockIndexScan(1L);

    // when
    final var visited = collectVisitedJobs();

    // then
    assertThat(visited).containsExactly(1L);
  }

  private List<Long> collectVisitedJobs() {
    final List<Long> visited = new ArrayList<>();
    behavior.forEachParkedJob(
        processInstanceElement(),
        (jobKey, job) -> {
          visited.add(jobKey);
          return true;
        });
    return visited;
  }

  private ElementInstance processInstanceElement() {
    final var elementInstance = mock(ElementInstance.class);
    final var record = new ProcessInstanceRecord().setProcessInstanceKey(PROCESS_INSTANCE_KEY);
    when(elementInstance.getValue()).thenReturn(record);
    return elementInstance;
  }

  /** Feeds the given job keys, in order, to the predicate passed to visitJobsOfProcessInstance. */
  private void mockIndexScan(final long... jobKeys) {
    doAnswer(
            invocation -> {
              final LongPredicate visitor = invocation.getArgument(2);
              for (final long jobKey : jobKeys) {
                if (!visitor.test(jobKey)) {
                  break;
                }
              }
              return null;
            })
        .when(jobState)
        .visitJobsOfProcessInstance(eq(PROCESS_INSTANCE_KEY), anyLong(), any());
  }
}
