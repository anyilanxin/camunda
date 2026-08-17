/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.processinstance;

import io.camunda.zeebe.engine.processing.streamprocessor.writers.StateWriter;
import io.camunda.zeebe.engine.state.immutable.ElementInstanceState;
import io.camunda.zeebe.engine.state.immutable.JobState;
import io.camunda.zeebe.engine.state.immutable.JobState.State;
import io.camunda.zeebe.engine.state.instance.ElementInstance;
import io.camunda.zeebe.protocol.impl.record.value.job.JobRecord;
import io.camunda.zeebe.protocol.record.intent.JobIntent;
import java.util.ArrayDeque;
import java.util.EnumSet;
import java.util.Set;
import java.util.function.Function;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Parks jobs of a process instance so they are no longer handed out while the instance is
 * suspended, and finds them again one at a time so resume can un-park them without writing every
 * job of a large instance into a single record batch.
 *
 * <p>Jobs of called child instances are left untouched. {@link ElementInstanceState#getChildren}
 * does not return a child instance's root for the given element instance key, so the walk never
 * reaches those jobs. The {@code processInstanceKey} filter below is only a defensive check of that
 * boundary.
 */
@NullMarked
public final class ProcessInstanceSuspensionJobBehavior {

  /**
   * States that {@link JobIntent#SUSPENDED} may leave. Matches {@code JobSuspendedApplier}: secret
   * waiting is overridden so a later secret reactivation cannot put the job back into the hand-out
   * index while the process instance is still suspended.
   */
  private static final Set<State> SUSPENDABLE_STATES =
      EnumSet.of(State.ACTIVATABLE, State.WAITING_FOR_SECRET_RESOLUTION);

  /** The only state {@link JobIntent#RESUMED} leaves; see {@code JobResumedApplier}. */
  private static final Set<State> RESUMABLE_STATES = EnumSet.of(State.SUSPENDED);

  private final ElementInstanceState elementInstanceState;
  private final JobState jobState;
  private final StateWriter stateWriter;

  public ProcessInstanceSuspensionJobBehavior(
      final ElementInstanceState elementInstanceState,
      final JobState jobState,
      final StateWriter stateWriter) {
    this.elementInstanceState = elementInstanceState;
    this.jobState = jobState;
    this.stateWriter = stateWriter;
  }

  /**
   * Appends {@link JobIntent#SUSPENDED} for every suspendable job of the process instance ({@link
   * State#ACTIVATABLE} and {@link State#WAITING_FOR_SECRET_RESOLUTION}), which parks each job out
   * of the hand-out index.
   */
  public void suspendJobs(final long processInstanceKey) {
    final var processInstance = elementInstanceState.getInstance(processInstanceKey);
    if (processInstance == null) {
      return;
    }
    walk(
        processInstance,
        elementInstance -> {
          final var job = jobInStates(elementInstance, SUSPENDABLE_STATES);
          if (job != null) {
            stateWriter.appendFollowUpEvent(job.jobKey(), JobIntent.SUSPENDED, job.job());
          }
          return null; // never stop early: every suspendable job must be parked
        });
  }

  /**
   * Finds the first still-parked job of the process instance ({@link State#SUSPENDED}), without
   * changing its state. Returns as soon as one is found instead of walking the rest of the
   * instance, so a caller can un-park jobs one at a time across several commands instead of in a
   * single batch; see {@code ProcessInstanceResumeJobsProcessor}. Takes the already-loaded root
   * element instance so a per-cycle caller does not re-read it from state.
   */
  public @Nullable ParkedJob findNextParkedJob(final ElementInstance processInstance) {
    return walk(processInstance, elementInstance -> jobInStates(elementInstance, RESUMABLE_STATES));
  }

  /**
   * Walks the element-instance tree of the process breadth-first, calling {@code visitor} for each
   * element until it returns a non-null job, which the walk then returns; a visitor that always
   * returns null visits the whole tree. A queue instead of recursion keeps a deeply nested instance
   * from blowing the stack.
   */
  private @Nullable ParkedJob walk(
      final ElementInstance root, final Function<ElementInstance, @Nullable ParkedJob> visitor) {
    final long processInstanceKey = root.getValue().getProcessInstanceKey();
    final var elementInstances = new ArrayDeque<ElementInstance>();
    elementInstances.add(root);
    while (!elementInstances.isEmpty()) {
      final var elementInstance = elementInstances.poll();
      final var job = visitor.apply(elementInstance);
      if (job != null) {
        return job;
      }
      // defensive invariant, see class javadoc: getChildren never returns a child instance's root
      elementInstanceState.getChildren(elementInstance.getKey()).stream()
          .filter(child -> child.getValue().getProcessInstanceKey() == processInstanceKey)
          .forEach(elementInstances::add);
    }
    return null;
  }

  private @Nullable ParkedJob jobInStates(
      final ElementInstance elementInstance, final Set<State> states) {
    final long jobKey = elementInstance.getJobKey();
    if (jobKey <= 0 || !states.contains(jobState.getState(jobKey))) {
      return null;
    }
    final var job = jobState.getJob(jobKey);
    return job == null ? null : new ParkedJob(jobKey, job);
  }

  /** A job of the process instance in one of the states {@link #jobInStates} filters on. */
  public record ParkedJob(long jobKey, JobRecord job) {}
}
